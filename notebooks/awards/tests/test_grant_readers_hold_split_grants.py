"""The grant readers' split-grant hold (oxjob #2373): a record whose funder + number key another grant already owns (its DOI
key being bound to a different grant) keeps no funder, so Nightly Grants' DOI key and funder + number key never point at two grants
(NATIVE_STAGING_DISAGREE). Contract tests, offline; measured on dev on 1 Dec (matcher-legs-1130/queries/g42_hold.out).
"""
import json
import re
from pathlib import Path

AW = Path(__file__).resolve().parents[1]


def code(name):
    nb = json.loads((AW / f'{name}.ipynb').read_text())
    return '\n'.join(''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code')


CR, DC = code('CreateCrossrefAwards'), code('CreateDataCiteAwards')


def function(src):
    start = src.index('def hold_split_grants(')
    return src[start:src.index('\n\n\n', start)]


def test_one_function_in_both_readers():
    assert function(CR) == function(DC)
    assert 'openalex.awards.award_keys' in function(CR) and 'openalex.awards.award_entities' in function(CR)


def test_each_reader_holds_after_its_id_and_before_its_projection():
    for src, df, namespace in ((CR, 'df_resolved', 'crossref_grant'), (DC, 'df_staged', 'datacite_award')):
        calls = re.findall(rf'{df} = hold_split_grants\(([^)]*\([^)]*\)[^)]*)\)', src)
        assert len(calls) == 1 and calls[0].rstrip().endswith(f'"{namespace}"'), calls
        body = src[src.index('def ' + ('crossref_awards' if src is CR else 'datacite_awards') + '('):]
        assert body.index('id_hash = ') < body.index('hold_split_grants(') < body.index('id_hash.alias("id")')


def test_any_funder_that_splits_a_grant_is_held_even_once_written():
    f = function(CR)
    assert 'df.filter(F.col(funder_col).isNotNull())' in f and 'published' not in f.split('"""')[2]
    assert 'F.when(F.col("held_doi").isNull(), F.col(funder_col))' in f
