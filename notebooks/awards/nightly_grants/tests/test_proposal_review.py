"""New proposals for the weekly review (oxjob #2933): every OGrants record and DataCite proposal deposit not yet decided."""
import csv
import io
import tarfile

import pytest

from test_award_relations import ROOT
import award_proposals
import proposal_review as pr


def tarball(files, commit="c0ffee"):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": commit}) as tar:
        for name, text in files.items():
            data = text.encode("utf-8")
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_read_ogrants_keeps_each_records_front_matter_text_and_nothing_else():
    blob = tarball({"ogrants-main/_grants/a_b_2020.md": "---\ntitle: X\nstatus: funded\n---\nbody text",
                    "ogrants-main/_grants/broken_c_2021.md": "title: no front matter",
                    "ogrants-main/README.md": "---\ntitle: not a record\n---\n",
                    "ogrants-main/_grants/sub/d_e_2022.md": "---\ntitle: nested\n---\n"})
    records, commit = pr.read_ogrants(blob)
    assert commit == "c0ffee"
    assert records == {"a_b_2020": "title: X\nstatus: funded", "broken_c_2021": "title: no front matter"}


def test_datacite_versions_group_under_their_concept_with_the_earliest_title():
    groups = pr.group_versions([
        ("10.5281/zenodo.3", "Second title", "2026-02-01", "10.5281/zenodo.1", ["EC | 101"]),
        ("10.5281/zenodo.2", "First title", "2026-01-01", "10.5281/zenodo.1", ["EC | 101", "DFG | 7"]),
        ("10.60493/x1", "Alone", None, "not a doi", ["DFG | TO 198/27-1"])])
    assert groups == {"10.5281/zenodo.1": {"dois": ["10.5281/zenodo.1", "10.5281/zenodo.2", "10.5281/zenodo.3"],
                                           "title": "First title", "refs": ["DFG | 7", "EC | 101"]},
                      "10.60493/x1": {"dois": ["10.60493/x1"], "title": "Alone", "refs": ["DFG | TO 198/27-1"]}}
    twins = [("10.5281/zenodo.4", "B", "2026-01-01", None, []), ("10.5281/zenodo.4", "A", "2026-01-01", None, [])]
    assert pr.group_versions(twins) == pr.group_versions(twins[::-1])           # same title whatever order Spark returns


def write(path, cols, rows):
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def ledger_dir(tmp_path, decided_rows, served_rows=()):
    (tmp_path / "proposals").mkdir(exist_ok=True)
    write(tmp_path / "proposals" / "decided.csv", pr.DECIDED_COLUMNS, decided_rows)
    write(tmp_path / "proposals" / "award_proposals.csv", award_proposals.COLUMNS, list(served_rows))
    return tmp_path


def test_the_ledger_is_decided_csv_by_hash_plus_every_served_record(tmp_path):
    h = pr.text_hash("title: X")
    root = ledger_dir(tmp_path, [{"source": "ogrants", "source_id": "a_b_2010", "content_hash": h, "note": "not linked"},
                                 {"source": "datacite_proposal", "source_id": "10.5281/ZENODO.5", "content_hash": "", "note": "x"}],
                      [{"funder_id": "1", "funder_award_id": "N1", "url": "https://a.org", "work_id": "", "source": "ogrants",
                        "source_id": s, "asserted_by": "reviewer"} for s in ("c_d_2011", "a_b_2010")])
    dec = pr.decided(root)
    assert dec == {("ogrants", "a_b_2010"): {h}, ("datacite_proposal", "10.5281/zenodo.5"): {""}, ("ogrants", "c_d_2011"): {""}}
    assert pr.ledger(dec, "ogrants", ["a_b_2010"], h) == "decided"
    assert pr.ledger(dec, "ogrants", ["a_b_2010"], pr.text_hash("title: X\nstatus: funded")) == "changed"   # served, edited
    assert pr.ledger(dec, "ogrants", ["c_d_2011"], "anything") == "decided"
    assert pr.ledger(dec, "datacite_proposal", ["10.5281/zenodo.9", "10.5281/Zenodo.5"], "x") == "decided"   # by a version DOI
    assert pr.ledger(dec, "ogrants", ["new_one_2026"], "x") == "new"


@pytest.mark.parametrize("bad", [{"source": "curated", "source_id": "x", "content_hash": "", "note": ""},
                                 {"source": "ogrants", "source_id": "x", "content_hash": "not-a-hash", "note": ""},
                                 {"source": "ogrants", "source_id": " ", "content_hash": "", "note": ""}])
def test_a_bad_ledger_row_stops_the_run(tmp_path, bad):
    with pytest.raises(RuntimeError, match="DECIDED_ROW_INVALID"):
        pr.decided(ledger_dir(tmp_path, [bad]))


@pytest.mark.parametrize("line", ["ogrants,x", "ogrants,x,,note,extra"])
def test_a_short_or_long_ledger_line_stops_the_run(tmp_path, line):
    root = ledger_dir(tmp_path, [])
    (root / "proposals" / "decided.csv").write_text(",".join(pr.DECIDED_COLUMNS) + "\n" + line + "\n")
    with pytest.raises(RuntimeError, match="DECIDED_ROW_INVALID"):
        pr.decided(root)


def sources(n_ogrants=560, n_datacite=260):
    ogrants = {f"old_{i}_2020": f"title: Old {i}" for i in range(n_ogrants)}
    groups = {f"10.5281/zenodo.{i}": {"dois": [f"10.5281/zenodo.{i}"], "title": f"Old {i}", "refs": ["EC | 1"]}
              for i in range(n_datacite)}
    dec = {("ogrants", s): {pr.text_hash(t)} for s, t in ogrants.items()}
    dec.update({("datacite_proposal", c): {""} for c in groups})
    return ogrants, groups, dec


def test_only_new_and_changed_records_reach_the_reviewer():
    ogrants, groups, dec = sources()
    ogrants["old_0_2020"] = "title: Old 0\nstatus: funded"                       # edited after it was decided
    ogrants["demes_kyle_2025"] = "title: New"
    groups["10.60493/3wqe6-3f365"] = {"dois": ["10.60493/3wqe6-3f365"], "title": "Mikro- und Nanoplastik",
                                      "refs": ["DFG | TO 198/27-1"]}                # a real proposal: never skipped by its title
    rows = pr.new_records(ogrants, groups, dec)
    assert [(r["source_id"], r["state"]) for r in rows] == [("demes_kyle_2025", "new"), ("old_0_2020", "changed"),
                                                             ("10.60493/3wqe6-3f365", "new")]
    assert rows[0]["file"].endswith("/_grants/demes_kyle_2025.md") and rows[2]["url"] == "https://doi.org/10.60493/3wqe6-3f365"


@pytest.mark.parametrize("cut,error", [("ogrants", "SOURCE_TOO_SMALL"), ("datacite", "SOURCE_TOO_SMALL"),
                                       ("ledger", "SOURCE_TOO_SMALL"), ("too_many", "TOO_MANY_NEW")])
def test_a_broken_source_or_ledger_stops_the_run(cut, error):
    ogrants, groups, dec = sources()
    if cut == "ogrants":
        ogrants = dict(list(ogrants.items())[:pr.MIN_OGRANTS - 1])
    elif cut == "datacite":
        groups = dict(list(groups.items())[:pr.MIN_DATACITE - 1])
    elif cut == "ledger":
        dec = {}
    else:
        ogrants.update({f"new_{i}_2026": "title: New" for i in range(pr.MAX_NEW + 1)})
    with pytest.raises(RuntimeError, match=error):
        pr.new_records(ogrants, groups, dec)


def test_the_shipped_ledger_holds_the_4_to_10_dec_reviews():
    rows = list(csv.DictReader(open(ROOT / "proposals" / "decided.csv", newline="")))
    by = {}
    for r in rows:
        by.setdefault(r["source"], set()).add(r["source_id"])
    assert len(by["ogrants"]) >= 552 and len(by["datacite_proposal"]) >= 267    # each week adds to it
    assert len(pr.decided(ROOT)) >= pr.MIN_DECIDED
