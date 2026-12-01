"""authors_row_udf's body gives what udf_last_name_only gives (oxjob #2198: the Repo pipeline on serverless)."""

import pandas as pd
from pyspark.sql import Row

from openalex.dlt.normalize import enrich_author_rows, udf_last_name_only, _ENRICHED_AUTHOR_FIELDS

AFF = [{"name": "CERN", "department": None, "ror_id": "https://ror.org/01ggx4157"}]
AUTHORS = [
    {"given": "Jane", "family": "Doe", "name": "Jane Doe", "orcid": "0000-0001", "affiliations": AFF, "is_corresponding": True},
    {"given": " Ann ", "family": "Lee", "name": None, "orcid": None, "affiliations": None, "is_corresponding": None},
    {"given": None, "family": "Øster ", "name": "", "orcid": None, "affiliations": [], "is_corresponding": False},
    {"given": None, "family": None, "name": None, "orcid": None, "affiliations": None, "is_corresponding": None},
    {"given": "J.", "family": "Smith-Jones", "name": "None J. Smith-Jones", "orcid": None, "affiliations": AFF, "is_corresponding": None},
    None,
]


def _as_rows(author):
    if author is None:
        return None
    aff = author["affiliations"]
    return Row(**{**author, "affiliations": None if aff is None else [Row(**a) for a in aff]})


def test_same_output_as_the_pandas_udf():
    want = udf_last_name_only.func(pd.Series([AUTHORS, None, []]))
    got = [enrich_author_rows(None if lst is None else [_as_rows(a) for a in lst]) for lst in (AUTHORS, None, [])]
    for w, g in zip(want, got):
        if w is None:
            assert g is None
            continue
        assert len(w) == len(g)
        for wa, ga in zip(w, g):
            if wa is None:
                assert ga is None
                continue
            ga = dict(zip(_ENRICHED_AUTHOR_FIELDS, ga))
            aff = ga.pop("affiliations")
            assert {k: v for k, v in wa.items() if k != "affiliations"} == ga
            assert wa["affiliations"] == (None if aff is None else [a.asDict() for a in aff])
