"""Tests for the Taiwan FDA open-data harvester and parser. Every row here is made up."""
import csv
import io
import json
import os
import sys
import zipfile

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, ".."), os.path.join(HERE, "..", "..", "common"),
                os.path.join(HERE, "..", "..", "..", "trial_build", "lib")]
import harvest_tfda as h  # noqa: E402
import parse_tfda as p  # noqa: E402
import registry_trial as rt  # noqa: E402

HEAD = [h.APPLICANT, h.CODE, h.TITLE, h.PHASE, h.SCALE, "試驗目的", h.START, h.END, h.N_GLOBAL, h.N_TAIWAN, h.INDICATION,
        "主要評估指標", "納入條件", "排除條件", h.RECEIPT, h.UPDATED]
BASE = {h.APPLICANT: "範例製藥股份有限公司", h.CODE: "ABC-123-001", h.TITLE: "一項評估範例藥用於第二型糖尿病患者的第三期試驗",
        h.PHASE: "Phase Ⅲ", h.SCALE: "多國多中心", "試驗目的": "long text", h.START: "2024/01/01", h.END: "2026/12/31",
        h.N_GLOBAL: "300", h.N_TAIWAN: "30", h.INDICATION: "第二型糖尿病", "主要評估指標": "x", "納入條件": "x",
        "排除條件": "x", h.RECEIPT: "1139000001", h.UPDATED: "2024/12/20"}


def row(**over):
    names = {"code": h.CODE, "title": h.TITLE, "applicant": h.APPLICANT, "phase": h.PHASE, "scale": h.SCALE,
             "start": h.START, "end": h.END, "n_all": h.N_GLOBAL, "n": h.N_TAIWAN, "cond": h.INDICATION,
             "receipt": h.RECEIPT, "updated": h.UPDATED}
    return dict(BASE, **{names[k]: v for k, v in over.items()})


def write(path, rows, head=HEAD):
    out = io.StringIO()
    w = csv.writer(out, quoting=csv.QUOTE_ALL)
    w.writerow(head)
    w.writerows([[r.get(k, "extra") for k in head] for r in rows])
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("205_2.csv", "﻿" + out.getvalue())
    return str(path)


def run(tmp_path, *rows, head=HEAD):
    return {r["registration_number"]: r for r in
            h.harvest(log=lambda *_: None, path=write(tmp_path / "f.zip", rows, head))}


def facts(tmp_path, *rows):
    (r,) = run(tmp_path, *rows).values()
    return p.facts(r["raw"])


# ---- harvest

def test_one_record_per_receipt_with_every_version_in_a_stable_order(tmp_path):
    a, b = row(), row(updated="2025/06/01", n="31")
    one, two = run(tmp_path, b, a, a), run(tmp_path, a, b)
    assert list(one) == ["1139000001"]
    assert one["1139000001"]["raw"] == two["1139000001"]["raw"]    # neither row order nor exact copies change it
    r = one["1139000001"]
    assert [v[h.UPDATED] for v in json.loads(r["raw"])["versions"]] == ["2024/12/20", "2025/06/01"]
    assert str(r["registry_last_updated"]) == "2025-06-01 00:00:00"
    assert (r["rights"], r["raw_format"], r["registry_version"]) == ("ogdl-tw-1.0", "json", None)


def test_cleaning_cuts_contacts_and_long_text(tmp_path):
    r = run(tmp_path, row(cond="頭頸部癌\n0912345678", title="範例試驗 someone@example.org 02-2345-6789 的第三期試驗",
                          applicant="範例醫院 (02) 2345-6789"))["1139000001"]["raw"]
    assert "0912345678" not in r and "example.org" not in r and "2345" not in r
    assert "long text" not in r and "納入條件" not in r and "頭頸部癌" in r


def test_codes_and_receipts_are_not_mistaken_for_phones(tmp_path):
    r = run(tmp_path, row(receipt="0990012345", code="0912345678"))
    assert json.loads(r["0990012345"]["raw"])["versions"][0][h.CODE] == "0912345678"


def test_unknown_column_is_dropped_and_counted_missing_column_fails(tmp_path):
    r = run(tmp_path, row(), head=HEAD + ["執行狀態"])["1139000001"]
    assert "執行狀態" not in r["raw"] and h.DROPPED_UNKNOWN["執行狀態"] == 1
    with pytest.raises(RuntimeError, match="no longer has"):
        run(tmp_path, row(), head=[k for k in HEAD if k != h.PHASE])


def test_rows_without_a_receipt_tests_and_titleless_trials_are_left_out_and_counted(tmp_path):
    got = run(tmp_path, row(), row(receipt="", code="ABC-123-001"), row(receipt="移案BPA", code="OLD-1", title="舊試驗"),
              row(receipt="", code="NEW-9", title=""), row(receipt="9300001", code="T-1", title="NA"),
              row(receipt="9300002", code="T-2", title="T-2"), row(receipt="1129007566", code="TEST", start="2020/01/01"))
    assert list(got) == ["1139000001"]
    assert dict(h.LEFT_OUT) == {"rows without a usable receipt number: the trial is held through other rows": 1,
                                "rows without a usable receipt number: a trial we don't hold": 1,
                                "rows without a usable receipt number: an empty draft": 1,
                                "trials: no title in any version": 2, "trials: the registry's own test entries": 1}


def test_a_trial_filed_twice_is_one_record_under_the_older_receipt(tmp_path):
    got = run(tmp_path, row(receipt="1149000009", code="ABC 123-001", applicant="另一公司"), row())    # same title
    assert list(got) == ["1139000001"]
    assert {"id": "1149000009", "type": h.RECEIPT} in p.facts(got["1139000001"]["raw"])["secondary"]


def test_sister_trials_with_one_title_stay_two(tmp_path):
    assert len(run(tmp_path, row(), row(receipt="1139000002", code="ABC-123-002"))) == 2


def test_same_code_from_two_sponsors_stays_two(tmp_path):
    assert len(run(tmp_path, row(), row(receipt="1139000002", applicant="別家公司", title="完全不同的另一項第一期臨床試驗"))) == 2


def test_a_receipt_typed_on_another_trial_stays_with_its_own(tmp_path):
    other = row(code="XYZ-9", title="別的藥物用於乾癬的第二期試驗", start="2020/05/01", updated="2026/01/01")
    f = facts(tmp_path, row(), row(updated="2025/01/01"), other)
    assert f["secondary"][0]["id"] == "ABC-123-001" and f["last_updated_date"] == "2025-01-01"


def test_a_renamed_code_is_the_same_trial(tmp_path):
    f = facts(tmp_path, row(), row(code="CNEW1 (ABC-123-001)", title="換了題目的試驗", updated="2025/01/01"))
    assert [s["id"] for s in f["secondary"]] == ["CNEW1 (ABC-123-001)", "CNEW1", "ABC-123-001"]


def test_cut_short_download_is_not_complete(tmp_path):
    whole = write(tmp_path / "w.zip", [row()] * 50)
    assert h.complete(whole)
    data = open(whole, "rb").read()
    (tmp_path / "cut.zip").write_bytes(data[:len(data) // 2])
    assert not h.complete(tmp_path / "cut.zip")


class Reply:
    def __init__(self, body):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, n):
        yield self.body


def test_download_retries_until_the_file_is_whole_then_gives_up(tmp_path, monkeypatch):
    data = open(write(tmp_path / "w.zip", [row()]), "rb").read()
    replies, asked = [Reply(data[:40]), Reply(data)], []
    monkeypatch.setattr(h.requests, "get", lambda url, **k: asked.append(k["headers"]["User-Agent"]) or replies.pop(0))
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    assert h.complete(h.download(str(tmp_path / "d.zip"), log=lambda *_: None))
    assert asked == [h.UA] * 2
    replies[:] = [Reply(b"")] * 3
    with pytest.raises(RuntimeError, match="no complete file in 3 tries"):
        h.download(str(tmp_path / "d.zip"), log=lambda *_: None, tries=3)


def test_released_reads_the_datasets_own_date(monkeypatch):
    class About(Reply):
        def json(self):
            return {"result": {"modifiedDate": "2026-11-27 10:09:10"}}
    monkeypatch.setattr(h.requests, "get", lambda url, **k: About(b""))
    assert h.released(log=lambda *_: None) == "2026-11-27 10:09:10" and h.expected(log=lambda *_: None) is None


# ---- parse

def test_facts_of_a_multinational_trial(tmp_path):
    f = facts(tmp_path, row())
    assert (f["registry"], f["number"], f["landing_page_url"]) == ("tfda", "1139000001", "https://data.gov.tw/dataset/177198")
    assert f["phases"] == [3] and f["conditions"] == ["第二型糖尿病"] and f["countries"] == ["TW"]
    assert f["start"] == ["2024-01-01", True] and f["completion"] == ["2026-12-31", True]
    assert f["national"] is True and (f["enrollment"], f["enrollment_is_estimated"]) == (30, True)
    assert f["status"] is None and f["study_type"] is None and f["registration_date"] is None
    assert "sponsors" not in f and "範例製藥" not in json.dumps([rt.render(f), rt.slots(f)], ensure_ascii=False)    # an applicant is no sponsor
    assert rt.side(f)["applicant"] == "範例製藥股份有限公司"     # but a clue for the pair review
    _, rec, sl = p.parse(json.dumps({h.RECEIPT: "1139000001", "versions": [h.clean(row())]}))
    assert rec["start_date"] is None      # Taiwan's part: on the registration only
    assert rec["enrollment"] == 300 and rec["enrollment_is_estimated"]    # the number planned worldwide
    assert rec["primary_registration"]["start_date"] == "2024-01-01"
    assert rec["primary_registration"]["enrollment"] == 30
    assert sl["lead_sponsor"] is None and p.side(f)["protocol"] == ["ABC-123-001"]


def test_a_taiwan_only_trial_is_the_whole_trial(tmp_path):
    assert facts(tmp_path, row(scale="台灣單中心", n_all="30"))["national"] is False
    assert facts(tmp_path, row(scale="台灣多中心", n_all="0"))["national"] is False
    assert facts(tmp_path, row(scale="台灣多中心", n_all="300"))["national"] is True    # contradicts itself
    assert facts(tmp_path, row(scale="0"))["national"] is True


@pytest.mark.parametrize("printed,phases", [
    ("Phase Ⅰ", [1]), ("Phase Ⅱ", [2]), ("Phase Ⅲ", [3]), ("Phase Ⅳ", [4]), ("Phase Ⅰ,Phase Ⅱ", [1, 2]),
    ("Phase Ⅱ,Phase Ⅲ", [2, 3]), ("其他", []), ("0", []), ("", [])])
def test_phases(tmp_path, printed, phases):
    assert facts(tmp_path, row(phase=printed))["phases"] == phases


def test_a_new_phase_word_is_counted_not_guessed(tmp_path):
    p.UNMAPPED.clear()
    assert facts(tmp_path, row(phase="Phase V"))["phases"] == []
    assert p.UNMAPPED[("phase", "Phase V")] == 1


@pytest.mark.parametrize("start,end,want", [
    ("2024/01/01", "", ("2024-01-01", None)), ("1900/01/01", "2006/12/01", (None, "2006-12-01")),
    ("2024/05/01", "2023/05/01", (None, None)), ("", "", (None, None)), ("2024/1/1", "2024-13-99", (None, None))])
def test_dates(tmp_path, start, end, want):
    f = facts(tmp_path, row(start=start, end=end))
    assert (f["start"][0], f["completion"][0]) == want
    assert f["start"][1] is (True if want[0] else None)


@pytest.mark.parametrize("printed,n", [("30", 30), ("1,200", 1200), ("０", None), ("0", None), ("40-60", None),
                                       ("約9", None), ("NA", None), ("", None), ("３０", 30)])
def test_enrollment_only_plain_numbers(tmp_path, printed, n):
    assert facts(tmp_path, row(n=printed))["enrollment"] == n


def test_same_day_versions_the_new_value_wins_or_null(tmp_path):
    old = row(updated="2025/01/01", end="2026/12/31")
    stay, new = row(updated="2025/03/01", end="2026/12/31"), row(updated="2025/03/01", end="2028/12/31")
    assert facts(tmp_path, old, stay, new)["completion"][0] == "2028-12-31"
    assert facts(tmp_path, stay, new)["completion"][0] is None


def test_english_title_of_an_older_version_leads(tmp_path):
    en = "A Phase 3 Study of Examplemab in Adults With Type 2 Diabetes"
    f = facts(tmp_path, row(title=en), row(updated="2025/01/01"))
    assert (f["title"], f["scientific_title"]) == (en, BASE[h.TITLE])
    f = facts(tmp_path, row(), row(updated="2025/01/01", title="NA"))
    assert (f["title"], f["scientific_title"]) == (BASE[h.TITLE], None)


@pytest.mark.parametrize("printed,ids", [
    ("ABC-123-001", ["ABC-123-001"]),
    ("C1234567/XYZ35-031", ["C1234567/XYZ35-031", "C1234567", "XYZ35-031"]),
    ("BAY 12-3456 / 17451", ["BAY 12-3456 / 17451", "17451"]),
    ("X1V-MC-ABCD/ ISA: X1V-MC-EF01", ["X1V-MC-ABCD/ ISA: X1V-MC-EF01", "X1V-MC-ABCD", "X1V-MC-EF01"]),
    ("V114-019", ["V114-019"]), ("EPY3013/3014", ["EPY3013/3014"]),
    ("OEP-1101-001, version 3, 26 Nov 2007", ["OEP-1101-001"]), ("D616C28/Amendment number 1/Date: 29 June 2004", ["D616C28"]),
    ("191-094 AMEDNDMENT 2", ["191-094"]), ("Protocol Number: A201-HIV; Date: 11-Mar-2013", ["A201-HIV"]),
    ("Version1.0 March 07, 2008", []), ("2007/12/28 v1.3", []), ("未列編號", []), ("未列編號。第二版，97/10/3", []), ("NA", []),
    ("一項多中心開放標示之第二期研究以評估範例藥之安全性1", [])])
def test_protocol_codes(printed, ids):
    got = p.codes(printed)
    assert [c["id"] for c in got] == ids and {c["type"] for c in got} <= {"protocol"}


def test_numbers_of_other_registers_and_ethics_boards():
    assert p.codes("BMC2008-02 (EudraCT number: 2008-001234-16)") == [
        {"id": "BMC2008-02", "type": "protocol"}, {"id": "2008-001234-16", "type": "EudraCT"}]
    assert p.codes("IRB編號：KMU-F(I)-20200122") == [{"id": "KMU-F(I)-20200122", "type": "IRB"}]
    assert rt.registry_number(p.codes("NCT01234567")[0]["id"]) == ("nct", "NCT01234567")


@pytest.mark.parametrize("printed,names", [
    ("• 晚期實體腫瘤\n• 頭頸部鱗狀細胞癌\n2. 肝癌；", ["晚期實體腫瘤", "頭頸部鱗狀細胞癌", "肝癌"]), ("適應症：慢性B型肝炎", ["慢性B型肝炎"]),
    ("無", []), ("N/A", []), ("", []), ("主要目的:\n評估某藥的安全性", []), ("本試驗評估某藥用於肝癌之療效。", []),
    ("正接受標準治療(某藥或\n另一藥)且有蛋白尿的糖尿病", []), ("METASTATIC RENAL CELL\nCARCINOMA", []),
    ("High-Risk Primary\nMyelofibrosis", []), ("阿茲海默症\nAlzheimer's disease", ["阿茲海默症", "Alzheimer's disease"]),
    ("a.肝癌\nb.肺癌", ["肝癌", "肺癌"]), ("藥理分類：抑制劑。\n適應症：間歇性跛行", ["間歇性跛行"]), ("Part A: 晚期實體腫瘤", ["晚期實體腫瘤"]),
    ("尚未決定", []), ("不會申請適應症", []), ("放射診斷顯影劑", []), ("流感疫苗", []), ("預防流感", ["預防流感"]),
    ("晚期" * 30, []), ("Adult patients with tumors. The majority have lung cancer", [])])
def test_conditions_are_names(printed, names):
    assert p.conditions(printed) == names


def test_entities_are_decoded_and_odd_characters_gone(tmp_path):
    f = facts(tmp_path, row(title="範例藥&#174;用於糖&#23615;病&#65533;患者\r\n的第三期試驗", cond=" 氣喘"))
    assert f["title"] == "範例藥®用於糖尿病患者 的第三期試驗" and f["conditions"] == ["氣喘"]


def test_a_record_with_only_a_title(tmp_path):
    empty = {k: "" for k in HEAD}
    f = facts(tmp_path, dict(empty, **{h.TITLE: "只有題目的試驗", h.RECEIPT: "9300003", h.UPDATED: "2025/03/26"}))
    assert (f["secondary"], f["phases"], f["conditions"]) == ([], [], []) and f["enrollment"] is None
    assert f["start"] == [None, None] and f["national"] is True
    rec = rt.render(f)
    assert rec["display_name"] == "只有題目的試驗" and rec["sponsors"] == [] and rec["study_designs"] == []
    assert rec["primary_registration"]["license"] == "other-oa"
    p.slots(f), p.side(f)


@pytest.mark.parametrize("printed, ids", [
    ("XY1001/ABCD-101", ["XY1001/ABCD-101"]), ("XY201/XY201-A", ["XY201/XY201-A"]),
    ("XY-0683, Protocol 103-00", ["XY-0683, Protocol 103-00"]), ("2014-XY45/XY133", ["2014-XY45/XY133"]),
    ("ABC-12_TRIAL (CDE編號:108XXXX01.1)", ["ABC-12_TRIAL"]),
    ("ABCTRIAL", ["ABCTRIAL"]), ("Research Study Protocol v5.0", []), ("X-peptide", []), ("某藥第二版", []),
    ("XY-3475-B15 / AB-304", ["XY-3475-B15 / AB-304", "XY-3475-B15", "AB-304"]),
])
def test_a_number_that_is_not_the_trials_is_never_served_as_one(printed, ids):
    assert [x["id"] for x in p.codes(printed)] == ids
