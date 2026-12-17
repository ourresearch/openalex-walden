"""scripts/local/innovateuk_to_s3.py (oxjob #2014): one row per project from UKRI's participant rows, with the whole project's award
and its partners, Application Number kept as text, projects with no lead participant kept without one, and no upload unless asked. Offline, on small frames."""
import importlib.util
import json
import pathlib
import sys

import pytest

pd = pytest.importorskip("pandas")
pq = pytest.importorskip("pyarrow.parquet")

PATH = pathlib.Path(__file__).resolve().parent / "local" / "innovateuk_to_s3.py"
spec = importlib.util.spec_from_file_location("iuk_loader", PATH)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def row(number, who, lead, amount, app="00018181", region="London"):
    r = dict.fromkeys(m.COLUMN_MAPPING)
    r.update({"Project Number": number, "Participant Name": who, "Is Lead Participant": lead, "Award Offered (£)": amount, "Application Number": app, "Address Region": region,
              "Project Title": f"P{number}", "Project Start Date": "2020-01-01", "Innovate UK Product Type": "Collaborative R&D"})
    return r


@pytest.fixture
def files(monkeypatch):
    """Two 'files': the reader is replaced, so no Excel library is needed."""
    frames = {"new.xlsx": pd.DataFrame([row(1, "Helper Ltd", "No", 5.0), row(1, "Lead Ltd", "Yes", 10.0), row(1, "Second Lead", "Yes", 7.0),
                                        row(2, "Only Partner", "No", 3.0, "49521-361188")]),
              "old.xlsx": pd.DataFrame([row(3, "Old Lead", "Yes", 1.0, None)])}
    monkeypatch.setattr(m.pd, "read_excel", lambda p, **kw: frames[pathlib.Path(p).name])
    return frames


def run(monkeypatch, out, *extra):
    monkeypatch.setattr(sys, "argv", ["x", "new.xlsx", "old.xlsx", "--as-of", "20261207", "--output-dir", str(out), *extra])
    m.main()
    return pq.read_table(out / "innovateuk_projects_20261207.parquet").to_pandas().set_index("project_number")


def test_one_row_per_project(files, monkeypatch, tmp_path):
    d = run(monkeypatch, tmp_path)
    assert sorted(d.index) == [1, 2, 3]
    assert (d.loc[1, "participant_name"], d.loc[1, "award_amount"]) == ("Lead Ltd", 22.0), "the first lead's row, every partner's award"
    assert d.loc[1, "application_number"] == "00018181" and d.loc[2, "application_number"] == "49521-361188"


def test_a_project_with_no_lead_is_kept_without_one(files, monkeypatch, tmp_path):
    d = run(monkeypatch, tmp_path)
    assert pd.isna(d.loc[2, "participant_name"]) and d.loc[2, "award_amount"] == 3.0
    assert d.loc[2, "project_title"] == "P2" and d.loc[2, "start_date"] == "2020-01-01"


def test_uploads_only_when_asked_and_never_over_the_object_the_job_reads_today(files, monkeypatch, tmp_path):
    sent = []
    monkeypatch.setattr(m, "upload_to_s3", lambda p: sent.append(p.name) or True)
    run(monkeypatch, tmp_path)
    assert sent == []
    run(monkeypatch, tmp_path, "--upload")
    assert sent == ["innovateuk_projects_20261207.parquet"]


def test_a_changed_layout_stops(files, monkeypatch, tmp_path):
    files["new.xlsx"] = files["new.xlsx"].drop(columns=["Application Number"])
    with pytest.raises(SystemExit, match="Application Number"):
        run(monkeypatch, tmp_path)


def test_award_is_every_partners_and_the_partners_are_listed_once(files, monkeypatch, tmp_path):
    files["old.xlsx"] = pd.DataFrame([
        row(3, "ADVANCE ON GRANT FOR CATAPULT PROJECTS", "No", 500.0), row(3, "The Catapult  Ltd.", "No", 4.0), row(3, "THE CATAPULT LTD", "Yes", 6.0),
        row(3, "Queen's University", "No", 90.5), row(3, "Abroad SA", "No", None, region="Outside UK"), row(3, None, "No", 1.0),
        row(4, "No Figure Ltd", "Yes", None), row(5, "Advance Change Limited", "Yes", 8.0)])
    d = run(monkeypatch, tmp_path)
    assert d.loc[3, "award_amount"] == 101.5, "the advance is part of the grant, not on top of it"
    assert json.loads(d.loc[3, "organisations_json"]) == [
        {"role": "lead", "name": "THE CATAPULT LTD", "country": "GB", "award": 10.0}, {"role": "partner", "name": "Queen's University", "country": "GB", "award": 90.5},
        {"role": "partner", "name": "Abroad SA", "country": None, "award": None}]
    assert pd.isna(d.loc[4, "award_amount"]), "no figure stays blank, never 0"
    assert d.loc[5, "award_amount"] == 8.0, "a company called Advance is a partner"


def test_a_project_in_two_files_stops(files, monkeypatch, tmp_path):
    files["old.xlsx"] = pd.DataFrame([row(1, "Lead Ltd", "Yes", 10.0)])
    with pytest.raises(SystemExit, match="more than one file"):
        run(monkeypatch, tmp_path)


def test_an_award_that_is_text_stops(files, monkeypatch, tmp_path):
    files["old.xlsx"] = pd.DataFrame([row(3, "Old Lead", "Yes", "£900")])
    with pytest.raises(SystemExit, match="no number"):
        run(monkeypatch, tmp_path)


def test_an_object_that_exists_is_never_written_over(monkeypatch):
    calls = []
    monkeypatch.setattr(m, "find_aws_cli", lambda: "aws")
    monkeypatch.setattr(m.subprocess, "run", lambda a, **kw: calls.append(a[2]) or m.subprocess.CompletedProcess(a, 0, "", ""))
    assert m.upload_to_s3(pathlib.Path("innovateuk_projects_20261207.parquet")) is False and calls == ["ls"]
