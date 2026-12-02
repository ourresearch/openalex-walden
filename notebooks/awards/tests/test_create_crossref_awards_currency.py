"""CreateCrossrefAwards: a grant deposited with an amount and no currency takes its funder's documented currency (oxjob #2489).

On 30 Nov 2026, 7,149 served Crossref grants had an amount and no currency, all from 19 funders that never state one in their
deposits. The step keeps a deposit's own currency; only when there is none and the amount is above 0 does it use the funder's
currency from CURRENCY_WHEN_DEPOSIT_HAS_NONE, each entry sourced from the funder's own documents. An amount of 0 (4,711 grants,
4,477 of them HFSP fellowships) keeps no currency, so amount_usd stays NULL rather than 0; HFSP's USD covers only its research
grants (DOIs 10.52044/hfsp.rg...), since it pays fellowships in the host lab's currency."""
import ast
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CODE = [''.join(c['source']) for c in json.loads((ROOT / 'notebooks/awards/CreateCrossrefAwards.ipynb').read_text())['cells']
        if c['cell_type'] == 'code']
SRC = CODE[0]
MAP_NAME = 'CURRENCY_WHEN_DEPOSIT_HAS_NONE'


def currency_map():
    node = next(n for n in ast.parse(SRC).body if isinstance(n, ast.Assign) and n.targets[0].id == MAP_NAME)
    return ast.literal_eval(node.value)


def test_one_code_cell():
    assert len(CODE) == 1


def test_map_entries_are_funder_ids_and_iso_currencies_with_a_source():
    m = currency_map()
    assert len(m) == 19
    assert all(isinstance(k, int) and 4_000_000_000 < k < 10_000_000_000 for k in m)
    assert all(re.fullmatch(r'[A-Z]{3}', v) for v in m.values())
    block = SRC[SRC.index(MAP_NAME + ' = {'):SRC.index('\n}\n', SRC.index(MAP_NAME + ' = {'))]
    lines = [ln for ln in block.splitlines()[1:] if ln.strip()]
    assert len(lines) == len(m)
    assert all(re.search(r'#\s.+:\s+https?://\S+', ln) for ln in lines), 'every funder line names its source page'


def test_us_charities_are_usd_and_the_canadian_one_cad():
    m = currency_map()
    assert m[4320306095] == 'USD'          # American Cancer Society, 3,917 of the 7,149
    assert m[4320320338] == 'USD'          # HFSP: an international programme in Strasbourg that awards in US dollars
    assert m[4320319964] == 'CAD'          # Muscular Dystrophy Canada
    assert set(m.values()) == {'USD', 'CAD'}


def test_deposit_currency_wins_and_the_map_needs_an_amount_above_0():
    i = SRC.index('F.col("fund_struct.award-amount.currency")')
    cur = SRC[i:SRC.index('.alias("currency")', i)]
    assert cur.index('fund_struct.award-amount.currency') < cur.index('proj_struct.award-amount.currency') < cur.index(
        'currency_when_deposit_has_none')                               # the deposit's own currency always comes first
    assert ('F.coalesce(F.col("fund_struct.award-amount.amount"), F.col("proj_struct.award-amount.amount")) > 0'
            in cur)                                                   # same amount the step serves; 0 keeps no currency
    assert 'isNotNull()' not in cur
    assert 'currency_when_deposit_has_none(F.col("f_funder_id"), F.col("DOI"))' in cur  # the resolved funder, not the name


def test_fallback_is_null_for_other_funders_and_hfsp_fellowships():
    i = SRC.index('def currency_when_deposit_has_none')
    fn = SRC[i:SRC.index('\n\n', SRC.index('    return ', i))]
    assert 'F.lit(None).cast("string")' in fn and '.isin(ids)' in fn and 'otherwise(expr)' in fn
    assert 'F.when((funder_id != HFSP_FUNDER_ID) | F.lower(doi).startswith(HFSP_GRANT_DOI_PREFIX), expr)' in fn
    assert 'HFSP_FUNDER_ID, HFSP_GRANT_DOI_PREFIX = 4320320338, "10.52044/hfsp.rg"' in SRC
