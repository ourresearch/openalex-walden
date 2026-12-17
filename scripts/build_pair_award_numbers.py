#!/usr/bin/env python3
"""Writes notebooks/awards/PairAwardNumbersFunction.sql from notebooks/awards/pairing/pair_award_numbers.py (oxjob #2952).

The clause rule is one Python file: the body of the Unity Catalog function openalex.pdf.pair_award_numbers, which step 5p of
TagPdfAwardsIncremental and the PDF backfill call, and the module the tests import. The tagger job's first task publishes it.
Run: python3 scripts/build_pair_award_numbers.py [--check]     (--check fails if the committed notebook is stale)
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'notebooks' / 'awards' / 'pairing' / 'pair_award_numbers.py'
OUT = ROOT / 'notebooks' / 'awards' / 'PairAwardNumbersFunction.sql'
SIGNATURE = ('openalex.pdf.pair_award_numbers(section_text STRING, '
             'anchors ARRAY<STRUCT<funder_name: STRING, funder_id: BIGINT>>, '
             'cands ARRAY<STRUCT<funder_id: BIGINT, funder_award_id: STRING, own: BOOLEAN, fits: BOOLEAN, candidate: BOOLEAN>>, '
             'lineage ARRAY<STRUCT<funder_id: BIGINT, ancestor_id: BIGINT>>)')
RETURNS = 'ARRAY<STRUCT<funder_id: BIGINT, funder_award_id: STRING, verdict: STRING, why: STRING>>'


def notebook():
    body = SRC.read_text()
    if ';' in body:
        raise SystemExit(f'{SRC}: a semicolon cuts the dollar-quoted body on the SQL warehouse')
    return ('-- Databricks notebook source\n'
            '-- MAGIC %md\n'
            '-- MAGIC ### The PDF reader\'s clause rule (oxjob #2952)\n'
            '-- MAGIC\n'
            '-- MAGIC Written by `scripts/build_pair_award_numbers.py` from `notebooks/awards/pairing/pair_award_numbers.py`. The first task\n'
            '-- MAGIC of the job that runs TagPdfAwardsIncremental: step 5p gives each grant number to the funder its clause names with it.\n'
            '\n-- COMMAND ----------\n\n'
            f'CREATE OR REPLACE FUNCTION {SIGNATURE}\nRETURNS {RETURNS}\nLANGUAGE PYTHON DETERMINISTIC AS $$\n'
            f'{body}\nreturn pair_award_numbers(section_text, anchors, cands, lineage)\n$$\n')


if __name__ == '__main__':
    text = notebook()
    if '--check' in sys.argv:
        if OUT.read_text() != text:
            raise SystemExit(f'STALE: {OUT.relative_to(ROOT)} differs from {SRC.relative_to(ROOT)}: run scripts/build_pair_award_numbers.py')
        print('PASS: PairAwardNumbersFunction.sql matches pair_award_numbers.py')
    else:
        OUT.write_text(text)
        print(f'wrote {OUT.relative_to(ROOT)}')
