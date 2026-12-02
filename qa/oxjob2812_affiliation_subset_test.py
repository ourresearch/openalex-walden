#!/usr/bin/env python3
"""Guard test for CreateWorkAuthorships step 5b rule B's dataset branch (oxjob #2812).

On a dataset, a later seat with the same name and author id as an earlier seat folds into it, deposit or not, when one
seat's affiliations sit strictly inside the other's (compared on #1911's key: lowercase letters and digits; a seat with
none counts) or the next seat carries the same non-empty affiliations; the name is a full name ('Md.' not counting)
without a 'null' or 'placeholder' word, the byline has at most 100 seats, and the two seats don't carry two different
ORCIDs. The kept seat holds the union of both seats' affiliation strings. Equal affiliations on seats apart, no
affiliations on either seat, articles, initials-only names, crossing affiliations and two ORCIDs are left to rule B.
Reuses oxjob1861_one_seat_test's fixture builder (same SQL straight from the notebook, literal fixture works).

    python3 qa/oxjob2812_affiliation_subset_test.py   # warehouse: $DATABRICKS_SQL_WAREHOUSE_ID or the serverless default
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import oxjob1861_one_seat_test as base  # noqa: E402

seat, A = base.seat, base.A
O1, O2 = "https://orcid.org/0000-0003-0399-0700", "https://orcid.org/0000-0001-0000-0002"
PNNL, EMSL = "Pacific Northwest National Laboratory", "Environmental Molecular Sciences Laboratory"
DS = "dataset"  # deposit flag 'dataset': a DataCite dataset (oxjob1861_one_seat_test.build_sql)
# (label, deposit flag, seats, expected surviving names, extra checks)
CASES = [
    ("dataset, one creator twice, PNNL then PNNL + EMSL, one ORCID (W4414985979)", DS,
     [seat("Baker, Scott", A + "1", ras=[EMSL]), seat("Adkins, Joshua", A + "2", O1, ras=[PNNL]),
      seat("Adkins, Joshua", A + "2", O1, ras=[PNNL, EMSL]), seat("Law, Terry", A + "3", ras=[EMSL])],
     ["Baker, Scott", "Adkins, Joshua", "Law, Terry"], {"ras": {"Adkins, Joshua": [PNNL, EMSL]}}),
    ("dataset, subset without ORCIDs (W4415027191, 'Merchant, Sabeeha')", DS,
     [seat("Merchant, Sabeeha", A + "1", ras=["University of California, Berkeley"]), seat("Strenkert, Daniela", A + "2"),
      seat("Merchant, Sabeeha", A + "1", ras=["University of California, Berkeley", "Michigan State University"])],
     ["Merchant, Sabeeha", "Strenkert, Daniela"],
     {"ras": {"Merchant, Sabeeha": ["University of California, Berkeley", "Michigan State University"]}}),
    ("dataset, the fuller seat first", DS,
     [seat("Adkins, Joshua", A + "2", ras=[PNNL, EMSL]), seat("Adkins, Joshua", A + "2", ras=[PNNL])],
     ["Adkins, Joshua"], {"ras": {"Adkins, Joshua": [PNNL, EMSL]}}),
    ("dataset, one seat without affiliations, one ORCID on one seat", DS,
     [seat("Al-Refaie, Ahmed Faris", A + "1", O1), seat("Tennyson, Jonathan", A + "2", ras=["UCL"]),
      seat("Al-Refaie, Ahmed Faris", A + "1", ras=["University College London"])],
     ["Al-Refaie, Ahmed Faris", "Tennyson, Jonathan"], {"ras": {"Al-Refaie, Ahmed Faris": ["University College London"]}}),
    ("dataset, subset after punctuation is ignored (#1911's key), name order differs", DS,
     [seat("Adkins, Joshua", A + "2", ras=["Pacific Northwest National Laboratory."]),
      seat("Joshua Adkins", A + "2", ras=[PNNL, EMSL])],
     ["Adkins, Joshua"], {}),
    ("dataset, not a deposit (repository record), subset", "dataset_repo",
     [seat("Adkins, Joshua", A + "2", ras=[PNNL]), seat("Adkins, Joshua", A + "2", ras=[PNNL, EMSL])],
     ["Adkins, Joshua"], {}),
    ("dataset, the same affiliation on the next seat, no ORCID (JGI, 'Merchant, Sabeeha')", DS,
     [seat("Merchant, Sabeeha", A + "1", ras=["University of California, Berkeley"]),
      seat("Merchant, Sabeeha", A + "1", ras=["University of California Berkeley"]), seat("Strenkert, Daniela", A + "2")],
     ["Merchant, Sabeeha", "Strenkert, Daniela"], {}),
    ("dataset, equal affiliations on seats apart, no ORCID: left alone (two Yi Cuis at Stanford, W6893075525)", DS,
     [seat("Cui, Yi", A + "1", ras=["Stanford University"]), seat("Chen, Hao", A + "2"),
      seat("Cui, Yi", A + "1", ras=["Stanford University"])],
     ["Cui, Yi", "Chen, Hao", "Cui, Yi"], {"unchanged": True}),
    ("dataset, both seats without affiliations, adjacent: left alone (92/100 judged)", DS,
     [seat("Zhang, Qian", A + "1"), seat("Zhang, Qian", A + "1"), seat("Li, Wei", A + "2")],
     ["Zhang, Qian", "Zhang, Qian", "Li, Wei"], {"unchanged": True}),
    ("dataset, 'Rahman, Md.' twice at WorldFish: 'Md.' is a shortened given name, left alone (W4398579428)", DS,
     [seat("Rahman, Md.", A + "1", ras=["WorldFish"]), seat("Rahman, Md.", A + "1", ras=["WorldFish"])],
     ["Rahman, Md.", "Rahman, Md."], {"unchanged": True}),
    ("dataset, template placeholder creators: left alone (W4393419422)", DS,
     [seat("Placeholder <Place@Placeholder.Com>", A + "9", ras=["Placeholder"]),
      seat("Placeholder <Place@Placeholder.Com>", A + "9", ras=["Placeholder"])],
     ["Placeholder <Place@Placeholder.Com>", "Placeholder <Place@Placeholder.Com>"], {"unchanged": True}),
    ("dataset, both seats without affiliations: left alone (92/100 judged)", DS,
     [seat("Zhang, Qian", A + "1"), seat("Li, Wei", A + "2"), seat("Zhang, Qian", A + "1")],
     ["Zhang, Qian", "Li, Wei", "Zhang, Qian"], {"unchanged": True}),
    ("dataset, subset but two different ORCIDs: two people, left alone", DS,
     [seat("Adkins, Joshua", A + "2", O1, ras=[PNNL]), seat("Adkins, Joshua", A + "2", O2, ras=[PNNL, EMSL])],
     ["Adkins, Joshua", "Adkins, Joshua"], {"unchanged": True}),
    ("dataset, crossing affiliations: left alone", DS,
     [seat("Adkins, Joshua", A + "2", ras=[PNNL, "Univ A"]), seat("Adkins, Joshua", A + "2", ras=[PNNL, EMSL])],
     ["Adkins, Joshua", "Adkins, Joshua"], {"unchanged": True}),
    ("article deposit, subset: left alone (datasets only)", True,
     [seat("Adkins, Joshua", A + "2", ras=[PNNL]), seat("Adkins, Joshua", A + "2", ras=[PNNL, EMSL])],
     ["Adkins, Joshua", "Adkins, Joshua"], {"unchanged": True}),
    ("dataset, initials-only name, subset: left alone", DS,
     [seat("J. Adkins", A + "2", ras=[PNNL]), seat("J. Adkins", A + "2", ras=[PNNL, EMSL])],
     ["J. Adkins", "J. Adkins"], {"unchanged": True}),
    ("dataset, anonymised 'null.null' creators, subset: left alone (W7235137065)", DS,
     [seat("null.null", A + "9", ras=["Nanjing Medical University"]),
      seat("null.null", A + "9", ras=["Nanjing Medical University", "Jiangnan University"])],
     ["null.null", "null.null"], {"unchanged": True}),
    ("dataset of 101 seats, subset: left alone", DS,
     [seat("Adkins, Joshua", A + "2", ras=[PNNL])] + [seat(f"Author Number{k}", A + f"{100 + k}") for k in range(99)]
     + [seat("Adkins, Joshua", A + "2", ras=[PNNL, EMSL])],
     ["Adkins, Joshua"] + [f"Author Number{k}" for k in range(99)] + ["Adkins, Joshua"], {"unchanged": True}),
    ("identical full name on an article deposit, no ORCID: still left alone (rule B unchanged)", True,
     [seat("Yu Chen", A + "1"), seat("Li Wang", A + "2"), seat("Yu Chen", A + "1")],
     ["Yu Chen", "Li Wang", "Yu Chen"], {"unchanged": True}),
]


def build_sql():
    # 'dataset_repo': a dataset that is not a deposit (base's flag is deposit = truthy, dataset = 'dataset')
    sql = base.build_sql()
    for k, (_, pub, _, _, _) in enumerate(CASES):
        if pub == "dataset_repo":
            sql = sql.replace(f"SELECT {k} AS work_id, CAST(NULL AS TIMESTAMP) AS updated_datetime, TRUE AS deposit_byline, FALSE AS is_dataset",
                              f"SELECT {k} AS work_id, CAST(NULL AS TIMESTAMP) AS updated_datetime, FALSE AS deposit_byline, TRUE AS is_dataset", 1)
    return sql


run = base.run  # a runner (e.g. a capped one) may replace this module's run before main()


def main():
    base.CASES = CASES
    rows = globals()["run"](build_sql())
    failures = 0
    for wid, out, inp in rows:
        label, _, _, expected, checks = CASES[int(wid)]
        got = json.loads(out)
        names = [a["raw_author_name"] for a in got]
        ok = names == expected
        if ok and checks.get("unchanged"):
            ok = got == json.loads(inp)
        for name, want in checks.get("ras", {}).items():
            ok = ok and sorted(next(a for a in got if a["raw_author_name"] == name)["raw_affiliation_strings"]) == sorted(want)
        if ok and len(got) < len(json.loads(inp)):
            ok = [a["author_order_number"] for a in got] == list(range(len(got))) and got[-1]["author_position"] == (
                "last" if len(got) > 1 else "first")
        failures += not ok
        print(("PASS " if ok else "FAIL ") + label + ("" if ok else f"\n     got {names} {[a['raw_affiliation_strings'] for a in got]}\n     want {expected}"))
    print(f"{len(rows) - failures}/{len(rows)} passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
