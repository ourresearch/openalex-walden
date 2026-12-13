"""The parser against #3244's contract (oxjob #3257). Run: python3 -m pytest notebooks/clinical_trials/trial_build/tests

Golden files: trial_build/tests/golden/, a copy of the contract's golden/ at ../contract/PINNED_COMMIT, with the raw API
records beside them in golden/raw/. SAMPLE_PAGE (optional env var) points at one saved API page of 1,000 studies.
"""
import copy
import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
sys.path.insert(0, HERE)
import ctgov_parse as cp  # noqa: E402
import render_ctgov as ref  # noqa: E402  (the vendored reference itself)

GOLDEN = os.path.join(HERE, "golden")
CANARY = "CANARY-3257-sponsor-prose-must-not-pass"


def golden_pairs():
    for path in sorted(glob.glob(os.path.join(GOLDEN, "NCT*.json"))):
        nct = os.path.basename(path)[:-5]
        raw = os.path.join(GOLDEN, "raw", nct + ".json")
        yield nct, json.load(open(raw)), json.load(open(path))


def test_every_golden_study_renders_exactly():
    n = 0
    for nct, raw, want in golden_pairs():
        _, got, _ = cp.parse(json.dumps(raw))
        assert got == want, nct
        n += 1
    assert n == 50


def test_officials_slot_points_at_the_rendered_investigators():
    added, merged = 0, []
    for nct, raw, want in golden_pairs():
        _, _, sl = cp.parse(json.dumps(raw))
        kept = [o for o in sl["officials"] if o["record_index"] is not None]
        assert [o["record_index"] for o in kept] == list(range(len(kept))), nct
        n_off = len(((raw["protocolSection"].get("contactsLocationsModule") or {}).get("overallOfficials")) or [])
        added += any(o["position"] == n_off for o in sl["officials"])
        if len(kept) > len(want["investigators"]):  # the responsible party is an official already listed (v2.3)
            rp = kept.pop()
            assert rp["position"] == n_off and any(
                ref.same_person(rp["raw_author_name"], i["raw_author_name"]) for i in want["investigators"]), nct
            merged.append(nct)
        assert len(kept) == len(want["investigators"]), nct
        for o in kept:
            assert want["investigators"][o["record_index"]]["raw_author_name"] == o["raw_author_name"], nct
    assert added == 12   # the responsible-party investigators silver adds after the officials (v2.1)
    assert merged == ["NCT02556060", "NCT03973125"]


def test_one_person_is_one_investigator():
    """Pairs printed on one trial, the responsible party first, as the renderer asks (contract v2.3); the second list
    is different people on one trial."""
    for a, b in [("Zeliha Tülek", "Zeliha Tulek, PhD, Prof."), ("ShenFeng", "Feng Shen, MD"), ("Ji Xunming,MD,PhD", "Xunming Ji"),
                 ("Prof. Dr. Hartmut Doehner", "Hartmut Döhner, MD"), ("Sandra Lorena Girón Vargas", "Sandra L Giron, Msc"),
                 ("Cuesta-Vargas Antonio", "Antonio I Cuesta Vargas, PhD"), ("Antonio Guasch, M.D.", "Paolo Raggi and Antonio Guasch, MDs")]:
        assert ref.same_person(a, b), (a, b)
    for a, b in [("Aliaa Gamaleldin Aboulela", "Gamaleldin A. Elsawaf, PhD"), ("James C. Jackson", "Leslie J Crofford, MD"),
                 ("Glenn Green", "Colleen G Le Prell, PhD"), ("Wei Zhang", "Wei Li, MD"), ("Ahmed Abdelshafy", "Amal A Yousif, MD")]:
        assert not ref.same_person(a, b) and not ref.same_person(b, a), (a, b)
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT02556060.json")))
    rp = raw["protocolSection"]["sponsorCollaboratorsModule"]["responsibleParty"]
    off = raw["protocolSection"]["contactsLocationsModule"]["overallOfficials"][0]
    rp["investigatorFullName"], off["role"] = "Someone Else", "STUDY_CHAIR"
    key = lambda n, aff: ref.match_key("nct:NCT02556060", "investigator", n, aff)  # noqa: E731
    who = {"author": {"id": "https://openalex.org/A1", "display_name": "S. Lin"}}
    assert len(ref.render(copy.deepcopy(raw), {})["investigators"]) == 2
    (one,) = ref.render(copy.deepcopy(raw), {"investigators": {   # two names, one matched author: one entry, both roles
        key(off["name"], off.get("affiliation")): who, key("Someone Else", rp.get("investigatorAffiliation")): who}})["investigators"]
    assert one["raw_author_name"] == off["name"]
    assert [r["id"].rsplit("/")[-1] for r in one["contributor_roles"]] == ["study-chair", "principal-investigator"]


def test_merged_investigator_keeps_both_entries():
    """Contract v2.5: one person listed twice is one entry with both affiliations and institutions; two officials are
    one person only by the same letters or the same matched author; an email address is nobody."""
    for a, b in [("Suniti Solomon, MD", "Sunil S Solomon, PhD"), ("Bo Christensen, MD, PhD", "Morten B Christensen, MD, PhD"),
                 ("Li Wang", "Lei Wang"), ("Michael R Rickels, MD, MA", "Michael Ridell, PhD")]:
        assert not ref.same_name(a, b) and not ref.same_name(b, a), (a, b)
    for a, b in [("Khalid Siddiqui, MBBS-FCPS", "Khalid Siddiqui"), ("Nimer Assy, MD", "ASSY NIMER, MD"), ("ShenFeng", "Feng Shen, MD")]:
        assert ref.same_name(a, b) and ref.same_name(b, a), (a, b)
    assert not ref.is_person_official("[email removed]") and not ref.is_person_official("someone@example.org")
    assert ref.is_person_official("Jane Doe [email removed]")
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT02556060.json")))
    raw["protocolSection"]["sponsorCollaboratorsModule"]["responsibleParty"] = {"type": "SPONSOR"}
    off = raw["protocolSection"]["contactsLocationsModule"]["overallOfficials"]
    off[:] = [{"name": "Nimer Assy, MD", "affiliation": "Ziv Medical Center", "role": "STUDY_CHAIR"},
              {"name": "ASSY NIMER, MD", "affiliation": "ziv medical center.", "role": "STUDY_CHAIR"},
              {"name": "Nimer Assy", "affiliation": "Bar-Ilan University", "role": "PRINCIPAL_INVESTIGATOR"},
              {"name": "[email removed]", "affiliation": "Ziv Medical Center", "role": "STUDY_CHAIR"}]
    inst = lambda n, cc: {"id": f"https://openalex.org/I{n}", "display_name": str(n), "ror": None, "country_code": cc,  # noqa: E731
                          "type": "education", "lineage": [f"https://openalex.org/I{n}"]}
    key = lambda o: ref.match_key("nct:NCT02556060", "investigator", o["name"], o["affiliation"])  # noqa: E731
    (one,) = ref.render(copy.deepcopy(raw), {"investigators": {
        key(off[0]): {"institutions": [inst(2, "IL")]}, key(off[2]): {"institutions": [inst(1, "US")]}}})["investigators"]
    assert one["raw_affiliation_strings"] == ["Ziv Medical Center", "Bar-Ilan University"]
    assert [a["institution_ids"] for a in one["affiliations"]] == [["https://openalex.org/I2"], ["https://openalex.org/I1"]]
    assert [i["id"] for i in one["institutions"]] == ["https://openalex.org/I1", "https://openalex.org/I2"]
    assert one["countries"] == ["IL", "US"]
    assert [r["id"].rsplit("/")[-1] for r in one["contributor_roles"]] == ["study-chair", "principal-investigator"]


def test_excluded_studies_render_to_none():
    for nct in json.load(open(os.path.join(GOLDEN, "excluded.json"))):
        nct = nct if isinstance(nct, str) else nct.get("nct") or nct.get("id")
        raw = json.load(open(os.path.join(GOLDEN, "raw", nct + ".json")))
        assert cp.parse(json.dumps(raw))[1] is None, nct


def test_projection_changes_nothing_the_renderer_reads():
    for nct, raw, _ in golden_pairs():
        assert cp.parse(json.dumps(raw))[1] == ref.render(copy.deepcopy(raw), {}), nct


def plant(study):
    """Prose in every place a registry puts it, plus a field the allowlist has never heard of."""
    s = copy.deepcopy(study)
    p = s["protocolSection"]
    p.setdefault("descriptionModule", {}).update(briefSummary=CANARY, detailedDescription=CANARY)
    p.setdefault("eligibilityModule", {})["eligibilityCriteria"] = CANARY
    p["statusModule"]["whyStopped"] = CANARY
    for a in p.get("armsInterventionsModule", {}).get("armGroups", []):
        a["description"] = CANARY
    for i in p.get("armsInterventionsModule", {}).get("interventions", []):
        i["description"] = CANARY
    for k in ("primaryOutcomes", "secondaryOutcomes"):
        for o in p.get("outcomesModule", {}).get(k, []):
            o["description"] = CANARY
    p["identificationModule"]["brandNewProseField"] = CANARY
    p["identificationModule"].setdefault("orgStudyIdInfo", {})["link"] = CANARY
    di = p.setdefault("designModule", {}).setdefault("designInfo", {})
    di["interventionModelDescription"] = CANARY
    di.setdefault("maskingInfo", {}).update(maskingDescription=CANARY, whoMasked=[CANARY])
    p["sponsorCollaboratorsModule"].setdefault("leadSponsor", {})["note"] = CANARY
    p["brandNewModule"] = {"text": CANARY}
    s["resultsSection"] = {"participantFlowModule": {"recruitmentDetails": CANARY}}
    s["documentSection"] = {"largeDocumentModule": {"noProtocolText": CANARY}}
    return s


def test_canary_never_passes_the_allowlist():
    for nct, raw, _ in golden_pairs():
        planted = plant(raw)
        assert CANARY in json.dumps(planted)
        study, record, sl = cp.parse(json.dumps(planted))
        assert CANARY not in json.dumps(study), nct
        assert CANARY not in json.dumps(record), nct
        assert CANARY not in json.dumps(sl), nct


def test_slots_positions_and_record_indexes():
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT01131676.json")))  # EMPA-REG: 615 sites, chair is the company
    study, rec, sl = cp.parse(json.dumps(raw))
    assert len(sl["sites"]) == len(rec["sites"]) == 615
    assert [s["position"] for s in sl["sites"]] == list(range(615))
    assert all(s["raw_institution_name"] == r["raw_institution_name"] for s, r in zip(sl["sites"], rec["sites"]))
    kept = [o for o in sl["officials"] if o["record_index"] is not None]
    assert len(kept) == len(rec["investigators"])
    assert rec["sponsors"][0]["is_lead"] and sl["lead_sponsor"]["raw_institution_name"] == rec["sponsors"][0]["raw_institution_name"]
    assert any(x["registry"] == "eudract" and x["number"] == "2009-016178-33" for x in sl["secondary_ids"])


def test_position_keyed_matches():
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT00593450.json")))  # CATT: 59 sites, 5 officials
    study, rec0, sl = cp.parse(json.dumps(raw))
    inst = {"id": "https://openalex.org/I1", "display_name": "X", "ror": None, "country_code": "US",
            "type": "education", "lineage": ["https://openalex.org/I1"]}
    site3 = sl["sites"][3]["raw_institution_name"]
    rec = cp.render(study, cp.matches(sites={3: (site3, inst)}))
    hit = [i for i, s in enumerate(rec["sites"]) if s["institution"]["id"]]
    assert 3 in hit and all(rec["sites"][i]["raw_institution_name"] == site3 for i in hit)
    assert rec["institutions"] == [inst] and rec["institutions_distinct_count"] == 1
    # the same printed name matched two ways keeps neither
    other = dict(inst, id="https://openalex.org/I2")
    clash = cp.matches(sites={3: (site3, inst), 4: (site3, other)})
    assert site3 not in clash["sites"]


def test_phone_numbers_and_removed_emails_leave_names_and_affiliations():
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT00593450.json")))
    raw = copy.deepcopy(raw)
    off = raw["protocolSection"]["contactsLocationsModule"]["overallOfficials"]
    off[0]["name"] = "Alexey Medvedchikov, +431801057896"
    off[0]["affiliation"] = "[email removed]"
    rec = cp.parse(json.dumps(raw))[1]
    inv = rec["investigators"][0]
    assert inv["raw_author_name"] == "Alexey Medvedchikov" and inv["author"]["display_name"] == "Alexey Medvedchikov"
    assert inv["raw_affiliation_strings"] == [] and inv["affiliations"] == []


def test_phone_pattern():
    for text, want in [("Alexey Medvedchikov, +431801057896", "Alexey Medvedchikov"),
                       ("+1 877 822 9493 (UCB)", "(UCB)"),
                       ("Call 1-877-285-4559 now", "Call now"),
                       ("Chapel Hill,NC 27599-7155", "Chapel Hill,NC 27599-7155"),
                       ("Atakum 55139", "Atakum 55139"),
                       ("[email removed]", None)]:
        assert cp.clean_text(text) == want, text


def test_doi_from_citation():
    assert cp.doi_in("Zinman B, et al. N Engl J Med. 2015;373:2117. doi: 10.1056/NEJMoa1504720.") == "10.1056/nejmoa1504720"
    assert cp.doi_in("no doi here") is None


def test_projection_and_cleaning_change_only_phones_on_a_sample_page():
    path = os.environ.get("SAMPLE_PAGE")
    if not path:
        return
    for s in json.load(open(path))["studies"]:
        nct = s["protocolSection"]["identificationModule"]["nctId"]
        got, want = cp.parse(json.dumps(s))[1], ref.render(copy.deepcopy(s), {})
        if got != want:  # the only intended difference: officials' names and affiliations, cleaned of phones
            # and emails (a name the renderer dropped for its digits can come back as a person once cleaned)
            assert set(k for k in got if got[k] != want[k]) <= {"investigators", "investigators_count"}, nct
            if len(got["investigators"]) == len(want["investigators"]):
                for g, w in zip(got["investigators"], want["investigators"]):
                    assert g["contributor_roles"] == w["contributor_roles"], nct
                    assert len(g["raw_author_name"]) <= len(w["raw_author_name"]), nct


def test_contract_files_are_the_pinned_ones():
    """On desk, the vendored contract equals #3244's at the pinned commit (skipped elsewhere): its final folder, or
    the draft's while v3 is a draft. revendor.sh copies it; nothing here is edited by hand."""
    import subprocess
    contract = os.path.join(HERE, "..", "contract")
    pin = open(os.path.join(contract, "PINNED_COMMIT")).read().strip()
    repo = os.path.expanduser("~/ox/oxjobs")
    if not os.path.isdir(repo):
        return
    draft = "draft" in json.load(open(os.path.join(contract, "fields.json")))["contract_version"]
    for f in ("fields.json", "schema.json", "vocabularies.json", "mappings/trial-statuses.json", "mappings/intervention-types.json"):
        theirs = subprocess.run(["git", "-C", repo, "show", f"{pin}:working/clinical-trials-schema/contract{'-v3-draft' if draft else ''}/{f}"],
                                capture_output=True, text=True).stdout
        assert theirs == open(os.path.join(contract, f)).read(), f


def test_every_mapped_word_has_a_value_of_the_contract():
    fields = {f["path"]: f for f in json.load(open(os.path.join(HERE, "..", "contract", "fields.json")))["fields"]}
    for vocabulary, path in (("trial-statuses", "status.id"), ("intervention-types", "interventions[].type.id")):
        ids = {x.rsplit("/", 1)[1] for x in fields[path]["enum"]}
        assert set(ref.NAMES[vocabulary]) == ids, vocabulary
        for registry, words in ref.WORDS[vocabulary].items():
            assert set(words.values()) - {None} <= ids, (vocabulary, registry)
            assert all(w == w.strip() for w in words), (vocabulary, registry)
    served = {"nct", "isrctn", "drks", "eclaire", "humres", "renis", "healthcanada", "tfda"}
    assert served <= set(ref.WORDS["trial-statuses"]) and served <= set(ref.WORDS["intervention-types"])


def test_a_word_the_mapping_lacks_is_null_and_reported_once():
    ref.take_new_words()
    raw = json.load(open(os.path.join(GOLDEN, "raw", "NCT00593450.json")))
    raw["protocolSection"]["statusModule"]["overallStatus"] = "PAUSED"
    raw["protocolSection"]["armsInterventionsModule"]["interventions"][0]["type"] = "ROBOT"
    rec = cp.parse(json.dumps(raw))[1]
    assert rec["status"] is None and rec["last_known_status"] is None
    assert rec["primary_registration"]["raw_status"] == "PAUSED" and rec["interventions"][0]["type"] is None
    assert set(ref.take_new_words()) == {("trial-statuses", "nct", "PAUSED"), ("intervention-types", "nct", "ROBOT")}
    assert ref.take_new_words() == []
    assert ref.word_id("trial-statuses", "nct", "WITHHELD") is None and ref.word_id("intervention-types", "isrctn", "") is None
    assert ref.take_new_words() == []   # known words without a value are not news


def test_a_change_in_clinicaltrials_govs_lists_is_named():
    import registry_words as rw
    names = {"COMPLETED": "Completed", "ACTIVE_NOT_RECRUITING": "Active, not recruiting"}
    label = lambda v, slug: names.get(v) or (ref.NAMES["trial-statuses"][slug] if slug else v)  # noqa: E731
    enums = [{"type": "Status", "values": [{"value": v, "legacyValue": label(v, s)} for v, s in ref.WORDS["trial-statuses"]["nct"].items()]},
             {"type": "InterventionType", "values": [{"value": v, "legacyValue": "Biological"} for v in ref.WORDS["intervention-types"]["nct"]]}]
    assert rw.standard_changes(enums) == []
    changed = copy.deepcopy(enums)
    changed[0]["values"][0]["legacyValue"] = "Renamed"
    changed[0]["values"].append({"value": "PAUSED", "legacyValue": "Paused"})
    changed[1]["values"].pop()
    assert len(rw.standard_changes(changed)) == 3
    assert any("PAUSED" in x for x in rw.standard_changes(changed)) and any("dropped" in x for x in rw.standard_changes(changed))
    assert len(rw.standard_changes([])) == 2   # an empty answer is news, not "the same"


def test_an_orcid_finds_its_person_before_a_name_does():
    def person(name, orcid, role):
        return {"author": {"id": None}, "institutions": [], "countries": [], "raw_affiliation_strings": [], "affiliations": [],
                "contributor_roles": [{"id": role}], "raw_author_name": name, "raw_orcid": orcid}
    people = []
    for p in (person("Ana Lee", None, "a"), person("Beth Ray", "X", "b"), person("Ana Lee", "X", "c"), person("Beth Ray", "Y", "d")):
        ref.add_investigator(people, p, ref.same_name)
    assert [(p["raw_author_name"], p["raw_orcid"]) for p in people] == [("Ana Lee", None), ("Beth Ray", "X"), ("Beth Ray", "Y")]


def test_two_years_before():
    import datetime as dt
    assert ref.two_years_before(dt.date(2026, 12, 12)) == "2024-12-12" and ref.two_years_before(dt.date(2028, 2, 29)) == "2026-02-28"


def test_old_email_markers_never_served():
    nct, raw, want = next(iter(golden_pairs()))
    raw = copy.deepcopy(raw)
    ident = raw["protocolSection"]["identificationModule"]
    ident["secondaryIdInfos"] = (ident.get("secondaryIdInfos") or []) + [{"id": "[email removed]"}]
    ident["officialTitle"] = (ident.get("officialTitle") or "T") + " (email: [email removed])"
    rec = cp.parse(json.dumps(raw))[1]
    assert "email removed" not in json.dumps(rec) and "removed" not in json.dumps(rec["secondary_ids"])

