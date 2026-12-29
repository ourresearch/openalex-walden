"""CreateCrossrefAwards: FRQ's deposits from before October 2026 give no amount, and its running-total days no dates (oxjob #2488).

Until 15 Dec 2026 InsertCrossrefAwardsToRaw blanked every FRQ amount and kept the currency: 28,940 grants served "CAD" and no
amount. FRQ deposited 25,580 of them right again on 23-24 Nov, so the rule is on the deposit day, not on the funder: a grant FRQ
deposits again gets its amount the next night, with no list to maintain."""
import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def code(name):
    cells = json.loads((ROOT / f'notebooks/awards/{name}.ipynb').read_text())['cells']
    return next(''.join(c['source']) for c in cells if c['cell_type'] == 'code')


SRC, INSERT = code('CreateCrossrefAwards'), code('InsertCrossrefAwardsToRaw')


def constants():
    out = {}
    for n in ast.parse(SRC).body:
        if isinstance(n, ast.Assign) and any('FRQ_DOI_PREFIX' in ast.unparse(t) or 'LAST_END_YEAR' in ast.unparse(t) for t in n.targets):
            names = [ast.unparse(t) for t in (n.targets[0].elts if isinstance(n.targets[0], ast.Tuple) else n.targets)]
            values = ast.literal_eval(n.value)
            out.update(zip(names, values if isinstance(values, tuple) else (values,)))
    return out


def rule(doi, deposited, end_year=None):
    """(amount served, dates served, end date served) as the notebook's expressions read them."""
    c, day = constants(), (deposited or '')[:10]
    frq = doi.lower().startswith(c['FRQ_DOI_PREFIX'])
    amount, dates = not frq or day >= c['FRQ_AMOUNTS_SINCE'], not frq or bool(day) and day not in c['FRQ_RUNNING_TOTAL_DAYS']
    return amount, dates, dates and end_year is not None and end_year <= c['LAST_END_YEAR']


def test_rule_on_real_deposits():
    assert rule('10.69777/271266', '2026-11-23T16:00:00Z', 2025) == (True, True, True)      # redeposited: 90,000, as FRQ's page
    assert rule('10.69777/337573', '2026-06-05T11:38:45Z', 2028) == (False, False, False)   # running total: 207,080,380
    assert rule('10.69777/2005768', '2026-08-17T23:47:28Z', 2028) == (False, True, True)    # 40,000 deposited, 20,000 on FRQ's page
    assert rule('10.69777/2013106', '2026-10-07T19:42:59Z', 2027) == (True, True, True)     # October on: 1,500, as FRQ's page
    assert rule('10.69777/362451', '2025-05-23T16:50:39Z', 2025) == (False, True, True)     # older deposit: no amount, its own dates
    assert rule('10.69777/343764', '2026-11-24T00:00:00Z', 4050) == (True, True, False)     # FRQ's own typo: no end date
    assert rule('10.69777/1', None, 2025)[:2] == (False, False)                             # no deposit day: not trusted
    assert rule('10.46936/x', '2026-06-04T00:00:00Z', 2025) == (True, True, True)           # other funders' June deposits stay


def test_the_notebook_applies_the_rule():
    assert 'F.lower(F.col("DOI")).startswith(FRQ_DOI_PREFIX), F.substring(F.col("deposited.date-time"), 1, 10)' in SRC
    assert 'amount_ok = F.coalesce(~is_frq | (deposit_day >= FRQ_AMOUNTS_SINCE), F.lit(False))' in SRC
    assert 'dates_ok = F.coalesce(~is_frq | ~deposit_day.isin(FRQ_RUNNING_TOTAL_DAYS), F.lit(False))' in SRC
    for column in ('amount', 'currency'):                                        # blanked together: never a currency alone
        head = SRC[:SRC.index(f')).alias("{column}")')]
        assert head[head.rindex('F.when(amount_ok, F.coalesce('):].count('.alias(') == 0
    assert 'F.when(dates_ok & (end_parts[0] <= LAST_END_YEAR), end_parts).alias("end_parts")' in SRC
    start = SRC[:SRC.index('.alias("start_parts")')]
    assert start[start.rindex('F.when('):].startswith('F.when(dates_ok, F.coalesce(')


def test_insert_has_no_funder_special_case():
    assert '4320331165' not in INSERT and 'CASE' not in INSERT
    assert '\n    amount,\n    currency,\n' in INSERT


def test_the_word_null_is_no_title():
    assert 'title = F.col("proj_struct.project-title")[0]["title"]' in SRC
    assert 'F.when(F.lower(F.trim(title)) != "null", title).alias("display_name")' in SRC
