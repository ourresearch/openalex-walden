#!/usr/bin/env python3
"""Offline checks for oxjob #2871: a deleted_works_guard_override row raises the deletions line (guard_fraction of live
works) and never lowers it, in TrackDeletedWorks and in delete_works. Runs the notebooks' own guard statements.

Run from any directory: python3 notebooks/end2end/tests/test_deleted_works_line.py   (also collected by pytest)
"""
import ast
import contextlib
import io
import json
from pathlib import Path

NB = Path(__file__).resolve().parents[2]
NOTEBOOKS = {  # notebook -> the names its guard counts with
    NB / 'end2end' / 'TrackDeletedWorks.ipynb': ('gone_count', 'current_count'),
    NB / 'elastic' / 'delete_works.ipynb': ('pending_count', 'live_count'),
}
LIVE = 450_000_000          # 0.5% = 2,250,000


def guard(path):
    """The statements that decide: `line = ...` and the ifs that test GUARD_OVERRIDE or GUARD_CAP, in order."""
    out = []
    for c in json.loads(path.read_text(encoding='utf-8'))['cells']:
        src = ''.join(c['source'])
        if c['cell_type'] != 'code' or 'line = int(GUARD_FRACTION' not in src:
            continue
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', '') == 'line':
                out.append(node)
            elif isinstance(node, ast.If) and {'GUARD_OVERRIDE', 'GUARD_CAP'} & {
                    n.id for n in ast.walk(node.test) if isinstance(n, ast.Name)}:
                out.append(node)
    out.sort(key=lambda n: n.lineno)
    assert len(out) == 4, f'{path.name}: expected the line, two guards and the warning, found {len(out)}'
    return compile(ast.Module(body=out, type_ignores=[]), path.name, 'exec')


def outcome(path, gone, override, cap):
    """'abort', 'warn' or 'pass'."""
    n, live = NOTEBOOKS[path]
    said = io.StringIO()
    try:
        with contextlib.redirect_stdout(said):
            exec(guard(path), {n: gone, live: LIVE, 'GUARD_FRACTION': 0.005, 'GUARD_OVERRIDE': override, 'GUARD_CAP': cap})
    except Exception as e:
        assert str(e).startswith('ABORT'), f'{path.name}: {e!r}'
        return 'abort'
    return 'warn' if 'WARN' in said.getvalue() else 'pass'


def test_line():
    for nb in NOTEBOOKS:
        for what, gone, override, cap, want in (
                ('no row, under the line', 2_250_000, False, None, 'pass'),
                ('no row, over the line', 2_250_001, False, None, 'abort'),
                ('24 Nov: 201,887 gone on a 95,000 row', 201_887, True, 95_000, 'warn'),
                ('exactly a small row', 95_000, True, 95_000, 'pass'),
                ('exactly the line on a small row', 2_250_000, True, 95_000, 'warn'),
                ('a small row keeps the line', 2_250_001, True, 95_000, 'abort'),
                ('exactly a big row', 5_150_000, True, 5_150_000, 'pass'),
                ('a big row raises the line', 4_294_644, True, 5_150_000, 'pass'),
                ('over a big row', 5_150_001, True, 5_150_000, 'abort'),
                ('an uncapped row or the parameter', 300_000_000, True, None, 'pass')):
            assert outcome(nb, gone, override, cap) == want, f'{nb.name}: {what}'


if __name__ == '__main__':
    test_line()
    print('ok')
