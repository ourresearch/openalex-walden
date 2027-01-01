"""Tests for the repo ingest policy filters (oxjob #881).

The filter itself needs a real SparkSession, so what is asserted here is the contract that
drifted: the constant, and that the rules are sourced from one vocabulary rather than a
hand-copied list.
"""

from openalex.dlt import repo_filters as rf
from openalex.dlt import repo_types as rt


def test_min_title_length_matches_the_rule_it_replaced():
    # Repo.py used the literal 5 inline; RepoBackfill.py had no title rule at all
    assert rf.MIN_TITLE_LENGTH == 5


def test_policy_filter_is_exported():
    # the point of the extraction: one callable both notebooks import
    assert callable(rf.apply_repo_policy_filters)


def test_filter_reads_the_shared_vocabulary():
    # not a hand-copied list -- if these ever stop being the same object, the drift is back
    assert rf.TYPES_TO_DELETE is rt.TYPES_TO_DELETE


def test_filter_signature_allows_column_overrides():
    # RepoBackfill and Repo name these columns identically today, but the filter should not
    # assume it
    import inspect
    params = inspect.signature(rf.apply_repo_policy_filters).parameters
    assert {"title_col", "type_col", "native_id_col"} <= set(params)


def test_endpoint_denylist_shape():
    # oxjob #881 round 2: 67 tier-A endpoints + pt.cision.com; oxjob #880 round 3: +10 item-level
    # digitization / periodical-issue endpoints. Every id is a non-empty string; the count is
    # asserted so an accidental paste-truncation fails loudly.
    assert len(rf.ENDPOINTS_TO_DELETE) == 77
    assert all(isinstance(e, str) and e for e in rf.ENDPOINTS_TO_DELETE)
    # the four individually-adjudicated verdicts (ENDPOINT_VERDICTS.md) are present
    assert {
        "2b57dfbd43207095dbc",  # pt.cision.com -- EDP media monitoring
        "05b312337ed8746c780",  # UBC ContentDM
        "db7d86c1ad782e15c55",  # server15795 ContentDM
        "215bbea87561a3ab940",  # CDAEA
    } <= rf.ENDPOINTS_TO_DELETE


def test_gallica_is_carved_not_denylisted():
    # the carve keeps monographies/manuscrits/periodiques:titres -- whole-endpoint removal
    # of Gallica would be wrong, so it must never appear in both structures
    assert "b6f3a90f96528af2baa" in rf.ENDPOINT_SETSPEC_DELETE
    assert "b6f3a90f96528af2baa" not in rf.ENDPOINTS_TO_DELETE
    prefixes = rf.ENDPOINT_SETSPEC_DELETE["b6f3a90f96528af2baa"]
    assert "gallica:typedoc:periodiques:fascicules" in prefixes
    # keep-classes must not be carved, even by prefix overlap
    for keep in ("gallica:typedoc:monographies", "gallica:typedoc:manuscrits",
                 "gallica:typedoc:periodiques:titres"):
        assert not any(keep.startswith(p) for p in prefixes)


def test_no_endpoint_in_both_structures():
    assert not set(rf.ENDPOINT_SETSPEC_DELETE) & rf.ENDPOINTS_TO_DELETE


def test_endpoint_filter_is_exported():
    import inspect
    assert callable(rf.apply_endpoint_filters)
    params = inspect.signature(rf.apply_endpoint_filters).parameters
    assert {"endpoint_col", "set_spec_col", "keep_when"} <= set(params)


def test_hispana_is_carved_not_denylisted():
    # oxjob #880/#881: heritage collections go, university-IR sets and the no-setSpec bucket stay
    import openalex.dlt.repo_filters as rf
    assert "0ef9aa4cd18142685bb" in rf.ENDPOINT_SETSPEC_DELETE
    assert "0ef9aa4cd18142685bb" not in rf.ENDPOINTS_TO_DELETE
    prefixes = rf.ENDPOINT_SETSPEC_DELETE["0ef9aa4cd18142685bb"]
    for heritage in ("eseceres", "bdmmadrid", "gal2", "hdmurcia", "historico_valencia"):
        assert any(heritage.startswith(p) for p in prefixes)
    for keep in ("gredos", "riunet", "idus", "uji", "bvandalucia", "historico_castellon"):
        assert not any(keep.startswith(p) for p in prefixes)


def test_round3_fanout_carves():
    # oxjob #880 round 3 (KEY_LEDGER_PLAN.md s 9): the ten whole endpoints and the set carves on
    # endpoints that stay harvested. Galiciana's 'duplicados' (digitized books) must survive.
    for whole in ("3e821e5524e99c846c7", "424791a2d217cbac04a",
                  "33c353ac55f2fe86ca4", "2464b7588f6c599ab7c", "e11d60e7cd398991490"):
        assert whole in rf.ENDPOINTS_TO_DELETE
        assert whole not in rf.ENDPOINT_SETSPEC_DELETE
    gal = rf.ENDPOINT_SETSPEC_DELETE["82fda151e563b16f718"]
    assert any("hemeroteca_1".startswith(p) for p in gal)
    assert not any("duplicados".startswith(p) for p in gal)
    assert "partner:CAH" in rf.ENDPOINT_SETSPEC_DELETE["4c3c0d4c422b7f8c3fc"]


def test_unc_is_a_keep_list_not_a_whole_endpoint_denial():
    # oxjob #880 round 3b: the 2026-09-04 whole-endpoint denial deleted the Journal of the North
    # Carolina Academy of Science (71 cited works, 208 citations) along with 1.38M finding-aid scans.
    unc = "7ccc21dda876bd4e680"
    assert unc not in rf.ENDPOINTS_TO_DELETE
    assert unc not in rf.ENDPOINT_SETSPEC_DELETE
    assert unc in rf.ENDPOINT_SETSPEC_KEEP
    kept = rf.ENDPOINT_SETSPEC_KEEP[unc]
    for scholarly in ("jncas", "nchh", "dmisc"):        # every set that produced a cited work
        assert scholarly in kept
    for item_level in ("01819", "03ddd", "00ddd", "sfc", "uars", "sohp", "dig_nccpa", "ead_tail"):
        assert not any(item_level.startswith(p) for p in kept)


def test_creighton_keeps_scholarly_communities_only():
    # oxjob #1822: Mission and Ministry's daily devotions merged into 900-copy works; the Law Library,
    # archives and fable collections are item-level. Every Creighton record carries com_/col_ setSpecs.
    kept = rf.ENDPOINT_SETSPEC_KEEP["rxkj05pw3utbma6mcx1n"]
    for scholarly in ("com_10504_16", "com_10504_21304", "col_10504_154071"):  # theses, DNP, law faculty
        assert scholarly in kept
    for junk in ("com_10504_50010", "com_10504_20", "com_10504_6125", "com_10504_72844", "com_10504_6124",
                 "com_10504_32532", "com_10504_55724", "com_10504_64275", "col_10504_34368", "com_10504_1"):
        assert not any(junk.startswith(p) for p in kept)


def test_keep_and_delete_structures_are_disjoint():
    # an endpoint must be governed by exactly one rule, or the filters contradict each other
    assert not set(rf.ENDPOINT_SETSPEC_KEEP) & set(rf.ENDPOINT_SETSPEC_DELETE)
    assert not set(rf.ENDPOINT_SETSPEC_KEEP) & rf.ENDPOINTS_TO_DELETE


def test_component_carve_is_scoped_to_figshare():
    # oxjob #1000: the suffix alone matches 25,612 real works (Technometrics' 18K-cite
    # 10.1198/tech.2005.s303, OJS galley DOIs). Only the figshare endpoint is carved.
    assert rf.COMPONENT_CARVE_NATIVE_ID_PREFIXES == ("oai:figshare.com",)
    import inspect
    params = inspect.signature(rf.apply_endpoint_filters).parameters
    assert {"native_id_col", "ids_col"} <= set(params)


def test_component_doi_suffix_regex():
    # The regex is interpolated into a Spark SQL string literal, so it must carry no backslash
    # escapes (a '\.' would be unescaped to a bare '.'); it must match the three component
    # classes and never a figshare-native DOI.
    import re
    assert "\\" not in rf.COMPONENT_DOI_SUFFIX
    rx = re.compile(rf.COMPONENT_DOI_SUFFIX)
    for component in ("10.1371/journal.pone.0274801.s001",
                      "10.1371/journal.ppat.1001173.t003",
                      "10.1371/journal.pgen.1011542.g001",
                      "10.1021/acsabm.0c01427.s001"):
        assert rx.search(component), component
    for real_work in ("10.6084/m9.figshare.12345678",
                      "10.6084/m9.figshare.12345678.v2",
                      "10.1371/journal.pone.0274801",
                      "10.4067/s0718-07642015000400001",
                      "10.1080/00131881.2024.2347977"):
        assert not rx.search(real_work), real_work


# ---- oxjob #1311: Cairn.info paratext headings ---------------------------------------------

def _fixture():
    import json, os
    path = os.path.join(os.path.dirname(__file__), "fixtures", "oxjob1311_cairn_titles.json")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def test_cairn_paratext_rule_is_scoped_to_the_two_cairn_endpoints():
    # both endpoints map to source S4406923042 (Cairn.info); the rule must never widen to the
    # generic endpoint structures, and the same headings on Crossref (1.76M) are out of scope
    assert rf.ENDPOINT_PARATEXT_TITLE_DELETE == {"asswjsx35xuxkrfsyfwn", "saf6vuotbas9qzkypz6j"}
    assert not rf.ENDPOINT_PARATEXT_TITLE_DELETE & rf.ENDPOINTS_TO_DELETE
    assert not rf.ENDPOINT_PARATEXT_TITLE_DELETE & set(rf.ENDPOINT_SETSPEC_DELETE)
    assert not rf.ENDPOINT_PARATEXT_TITLE_DELETE & set(rf.ENDPOINT_SETSPEC_KEEP)
    import inspect
    assert "title_col" in inspect.signature(rf.apply_endpoint_filters).parameters


def test_fold_title_matches_spark_translate_semantics():
    # same-length translate pairs, so str.translate and Spark translate() agree letter for letter
    assert len(rf.PARATEXT_FOLD_FROM) == len(rf.PARATEXT_FOLD_TO)
    assert rf.fold_title("  Pages  de\tDébut ") == "pages de debut"
    assert rf.fold_title("PRÉFACE") == "preface"
    assert rf.fold_title("Avant-Propos") == "avant-propos"
    assert rf.fold_title(None) is None
    assert rf.fold_title("   ") == ""
    # every exact heading is already in folded form (or the Spark side can never match it)
    for t in rf.PARATEXT_TITLES:
        assert rf.fold_title(t) == t, t


def test_paratext_patterns_are_plain_java_regexes():
    # no backslash escapes (the #1000 rule; these go through Column.rlike as literals, but the
    # habit keeps them safe if anyone ever moves them into an F.expr string)
    for p in rf.PARATEXT_TITLE_PATTERNS:
        assert "\\" not in p, p


def test_authored_headings_are_not_paratext():
    # the README's warning: "Introduction" can be a real chapter. These stay.
    for heading in ("Introduction", "Conclusion", "Présentation", "Éditorial", "Editorial",
                    "Prologue", "Épilogue", "Préambule", "Ouverture", "Conclusion générale",
                    "Introduction générale", "Chapitre 4. Modélisation de la crise ontologique (2)",
                    "Annexe 2. Grille d’évaluation des compétences sociales",
                    "Bibliographie des travaux scientifiques de jean lafond et de ses collaborateurs (1950-2020)",
                    "La psychomotricité", "Petit lexique de l’administration française"):
        assert not rf.is_paratext_title(heading), heading


def test_paratext_headings_are_matched_in_every_observed_form():
    for heading in ("Pages de début", "Pages de debut", "pages de fin", "Pages de Fin", "Páginas iniciales",
                    "Bibliographie", "BIBLIOGRAPHIE", "Bibliographie sélective", "Références bibliographiques",
                    "Préface", "Preface", "Préfacé", "Préface à l’édition française", "Avant-Propos", "Postface",
                    "Index", "Index des noms de personnes", "Index des noms cités", "Index nominum",
                    "Les auteurs", "Liste des auteurs", "Présentation des auteurs", "Remerciements",
                    "Glossaire", "Lexique", "Liste des abréviations", "Sigles et acronymes",
                    "Annexe", "Annexes", "Annexe 3", "Annexe II", "Notes", "Chronologie", "Avertissement",
                    "Front matter", "Back Matter", "Table des matières", "Sommaire", "Erratum", "Foreword"):
        assert rf.is_paratext_title(heading), heading


def test_rule_against_the_30_night_cairn_sample():
    # tests/fixtures/oxjob1311_cairn_titles.json: every distinct title the two Cairn endpoints
    # admitted in the 30 nights before 2026-09-22. 'paratext' is the reviewed set the rule must
    # remove, 'content' the headings it must keep. A pattern edit that widens or narrows the
    # rule fails here, with the title.
    fx = _fixture()
    assert fx["sample"]["paratext_distinct_titles"] == len(fx["paratext"])
    missed = [t for t in fx["paratext"] if not rf.is_paratext_title(t)]
    assert missed == [], missed[:20]
    claimed = [t for t in fx["content"] if rf.is_paratext_title(t)]
    assert claimed == [], claimed[:20]
    # the rule's footprint on the sample: 4.9% of records. A rewrite that claims a materially
    # different share of the same sample must update the fixture on purpose.
    assert 0.04 < fx["sample"]["paratext_records"] / fx["sample"]["records"] < 0.06


# oxjob #1647: cultural-heritage feeds (heritage_feeds.py is generated from the checked unit list).
def test_heritage_lists_shape():
    from openalex.dlt import heritage_feeds as hf
    ids = set(hf.HERITAGE_ENDPOINTS_TO_DELETE) | set(hf.HERITAGE_ENDPOINT_SETSPEC_DELETE)
    assert all(isinstance(e, str) and 19 <= len(e) <= 20 and e.isalnum() for e in ids)
    assert all(sets and all(isinstance(s, str) and s for s in sets) for sets in hf.HERITAGE_ENDPOINT_SETSPEC_DELETE.values())
    assert all(c == c.lower() and c.strip() == c and c for c in hf.HERITAGE_DATACITE_CLIENTS)
    # a set carve on an endpoint that is dropped whole would be dead code: the generator never writes one
    assert not set(hf.HERITAGE_ENDPOINT_SETSPEC_DELETE) & hf.HERITAGE_ENDPOINTS_TO_DELETE


def test_heritage_never_touches_digitized_print():
    # Heritage decision of 6 Nov 2026 (oxjob #1647): digitized old books and journals stay. Gallica, the University of
    # Michigan Library Repository and the Biodiversity Heritage Library are never listed whole. Michigan and BHL list no
    # set; Gallica lists only its own manuscripts type set (oxjob #2611), never its monographs or periodicals.
    from openalex.dlt import heritage_feeds as hf
    gallica = "b6f3a90f96528af2baa"
    protected = {gallica, "b54a0400f7544929302", "q6caunfjwsunh6wiqwpg"}
    assert not protected & hf.HERITAGE_ENDPOINTS_TO_DELETE
    assert not (protected - {gallica}) & set(hf.HERITAGE_ENDPOINT_SETSPEC_DELETE)
    assert set(hf.HERITAGE_ENDPOINT_SETSPEC_DELETE.get(gallica, ())) <= {"gallica:typedoc:manuscrits"}


def test_heritage_whole_endpoints_join_the_denylist_without_changing_it():
    from openalex.dlt import heritage_feeds as hf
    assert len(rf.ENDPOINTS_TO_DELETE) == 77  # the #881/#880 list is untouched; #1647 is a separate structure
    assert rf.HERITAGE_ENDPOINTS_TO_DELETE is hf.HERITAGE_ENDPOINTS_TO_DELETE


def test_sql_string_literal_escapes():
    assert rf.sql_string_literal("col_1") == "'col_1'"
    assert rf.sql_string_literal("a'b") == "'a\\'b'"
    assert rf.sql_string_literal("a\\b") == "'a\\\\b'"


def test_heritage_set_keys_are_endpoint_scoped():
    keys = rf.heritage_set_keys()
    assert keys == sorted(keys)
    assert all("|" in k and len(k.split("|", 1)[0]) in (19, 20) for k in keys)


def test_duquesne_carves_heritage_and_keeps_scholarship():
    # oxjob #2306 (ZD 29576): Duquesne Scholarship Collection, a Digital Commons feed registered whole. Records carry
    # their parent collections' sets, so a prefix that matched a parent would carve the journals under it.
    duq = rf.ENDPOINT_SETSPEC_DELETE["br61ggwmw4netdhyyxsi"]
    assert "br61ggwmw4netdhyyxsi" not in rf.ENDPOINTS_TO_DELETE
    for heritage in ("publication:university-archives", "publication:rotc", "publication:jfk-photos",
                     "publication:organ-photos", "publication:exhibit-libermann", "publication:vohp",
                     "publication:cssp-news-spiritan-news", "publication:spiritan-news-fr", "publication:id-animauna",
                     "publication:angolavol3", "publication:spiritana-monumenta-historica", "publication:spiritan-tc"):
        assert any(heritage.startswith(p) for p in duq), heritage
    for kept in ("publication:faculty", "publication:etd", "publication:dlr", "publication:law",
                 "publication:spiritan-collection", "publication:spiritan-horizons", "publication:memoire-spiritaine",
                 "publication:missao-espiritana", "publication:dsp", "publication:beth", "publication:gf",
                 "publication:dcli-special", "publication:law-faculty-scholarship", "publication:id",
                 "publication:spiritan-books", "publication:spiritan-papers", "publication:creative-nonfiction",
                 "publication:libermann-collection", "publication:spiritan-sm"):
        # publication:id (I/D bulletin, English) is carved through its parent id-animauna, never by its own name
        assert not any(kept.startswith(p) for p in duq), kept


def test_iris_unina_carves_non_works_and_keeps_publications():
    # oxjob #4335 (ZD 31655): IRIS UNINA, registered whole. Every record carries its type community, the catalogue root
    # (com_11588_611458) and its one type collection, so the carve names collections only, never a community: 8.10
    # doctoral theses sit in community 8 beside the carved 8.01-8.09.
    import re
    unina = rf.ENDPOINT_SETSPEC_DELETE["fzhy0ee0cpz1bylamb9o"]
    assert "fzhy0ee0cpz1bylamb9o" not in rf.ENDPOINTS_TO_DELETE
    assert "fzhy0ee0cpz1bylamb9o" not in rf.ENDPOINT_SETSPEC_KEEP
    assert all(re.fullmatch(r"col_11588_\d{6}", p) for p in unina), unina
    carved = {f"col_11588_{n}" for n in (611448, 611449, 611450, 611451, 611452, 611453, 611454, 611455, 611456,
                                         611431, 611432, 611434, 611435, 611438, 611439, 611440, 611445)}
    assert set(unina) == carved
    # the feed's other sets on 30 Dec (ListSets): communities, the root and the kept collections
    kept = ["com_11588_6114" + c for c in ("58", "59", "60", "61", "62", "63", "64", "65", "66")] + \
        ["col_11588_" + c for c in ("611407", "611408", "611409", "611410", "611411", "611412", "901139", "932424",
                                    "611413", "611414", "611415", "611416", "611417", "611418", "611419", "611420",
                                    "611421", "611422", "611423", "611424", "611425", "611426", "611427", "932425",
                                    "611428", "611429", "611430", "611433", "611436", "611437", "611441", "611442",
                                    "611443", "611444", "611446", "611447", "611457")]
    for s in kept:
        # the filter's own test: s LIKE '<p>%', '_' matching any one character
        assert not any(re.match(re.escape(p).replace("_", ".") + ".*$", s) for p in unina), s
    for s in carved:
        assert any(s.startswith(p) for p in unina), s


# --- oxjob #954 (ZD 29250): KUG Phaidra keep-rule, type hint and year fallback ---------------------------------------

def _kug_sample():
    import json
    import os
    path = os.path.join(os.path.dirname(__file__), "fixtures", "oxjob954_kug_phaidra_sample.json")
    with open(path, encoding="utf-8") as f:
        return {r["id"]: r for r in json.load(f)["records"]}


KUG = "oai:phaidra.kug.ac.at:"


def test_kug_rules_are_scoped_to_the_feed():
    # another repository's thesis, score or untyped record is never classed, never given a year
    assert rf.kug_phaidra_class("oai:phaidra.univie.ac.at:o:1", ["Text"], ["Masterarbeit, Wien, 2020"]) is None
    assert rf.kug_phaidra_class("oai:thesis.unipd.it:1", ["Text"], []) is None
    assert rf.kug_phaidra_class(None, ["Text"], []) is None
    assert rf.kug_phaidra_fallback_years("oai:other.org:1", [], ["Masterarbeit, Graz, 2020"]) == []
    for sql in (rf.kug_phaidra_drop_sql("native_id", "t", "d"), rf.kug_phaidra_types_sql("native_id", "t", "d"),
                rf.kug_phaidra_year_sql("native_id", "dt", "d")):
        assert "LIKE 'oai:phaidra.kug.ac.at:%'" in sql
        assert "\\" not in sql  # backslash-free: no SQL-literal escape rule applies


def test_kug_named_records_read_live_19_dec():
    s = _kug_sample()

    def cls(i):
        r = s[KUG + i]
        return rf.kug_phaidra_class(r["id"], r["type"], r["description"])

    def years(i):
        r = s[KUG + i]
        return rf.kug_phaidra_fallback_years(r["id"], r["date"], r["description"])

    # ZD 29250's thesis: typed master thesis, no dc:date, year in the degree note
    assert cls("o:137146") == "thesis" and years("o:137146") == ["2026"]
    # untyped ('Text') theses named only in the description
    assert cls("o:104990") == "thesis" and years("o:104990") == ["2020"]          # Bakkalaureatsarbeit
    assert cls("o:17529") == "thesis" and years("o:17529") == ["2009"]           # "master's Dissertation"
    assert cls("o:3326") == "thesis" and years("o:3326") == ["2010"]             # Schriftl. Pruefungsarb.
    assert cls("o:134260") == "thesis" and years("o:134260") == []               # Mag.-arb., has dc:date 2000
    # a published dissertation typed Buch/book keeps its book type
    assert cls("o:136998") == "publication"
    # LIT Verlag 1995, 'Zugl.: Oldenburg, Univ., Diss., 1992': the first line that ends in a year is the print's
    assert cls("o:126582") == "thesis" and years("o:126582") == ["1995"]
    # sound-engineering project reports: typed 'report' keeps it; untyped get the report hint
    assert cls("o:11190") == "publication"
    assert cls("o:127763") == "report" and years("o:127763") == ["2022"]
    assert years("o:92195") == ["2019"] and years("o:95610") == ["2019"]          # 'Juni 2019', '[2019]'
    # typed staff publication (KUGscholar)
    assert cls("o:127693") == "publication"
    # dropped: an autograph score, a big-band chart, an untyped KUGscholar poster
    assert cls("o:428") == "drop"
    assert cls("o:5761") == "drop"
    assert cls("o:134836") == "drop"


def test_kug_sample_class_counts():
    # stratified sample of the 'text' set walked whole on 19 Dec 2026 (9,917 records: thesis 3,010, publication 486,
    # report 35, drop 6,386); a regex edit that moves these counts must be looked at against the whole feed again.
    import collections
    s = _kug_sample()
    got = collections.Counter(rf.kug_phaidra_class(r["id"], r["type"], r["description"]) for r in s.values())
    assert got == collections.Counter(KUG_SAMPLE_COUNTS)
    # no kept record is a score, part or autograph by its dc:type
    for r in s.values():
        if rf.kug_phaidra_class(r["id"], r["type"], r["description"]) != "drop":
            assert not any("notation" in t.lower() or "musiknotation" in t.lower() for t in r["type"]), r["id"]


def test_kug_year_pattern_needs_a_line_end_and_a_non_digit_before():
    y = lambda d: rf.kug_phaidra_fallback_years(KUG + "o:1", [], [d])
    assert y("Masterarbeit, Universität für Musik und darstellende Kunst Graz, 2026\nMasterstudium; Gesang") == ["2026"]
    assert y("Toningenieurprojekt\n6.9.2018") == ["2018"]
    assert y("ISBN: 3825821999") == []            # the tail of a digit run is no year
    assert y("Dokumentation der künstlerischen Präsentationen") == []
    assert y("Partitur, 1847") == []              # 18xx is not taken (walden drops pre-1900 anyway)
    assert rf.kug_phaidra_fallback_years(KUG + "o:1", ["2001"], ["Masterarbeit, Graz, 2020"]) == []


KUG_SAMPLE_COUNTS = {"thesis": 136, "publication": 65, "report": 30, "drop": 33}


# --- oxjob #954 (ZD 29250): ITM's non-work communities and first-title rule ------------------------------------------

ITM = "pscnledn16po3sgcz5mc"


def test_itm_carve_is_exact_and_scoped():
    assert rf.itm_carved(ITM, ["col_20.500.12622_99", "com_20.500.12622_7"])            # Podcast
    assert rf.itm_carved(ITM, ["com_20.500.12622_6161", "com_20.500.12622_5998"])        # a policy
    assert rf.itm_carved(ITM, ["com_20.500.12622_6162", "com_20.500.12622_5998"])        # a law in Memoria Institucional
    # com_20.500.12622_7 is a prefix of com_20.500.12622_7952 (a book): exact match only
    assert not rf.itm_carved(ITM, ["com_20.500.12622_7952", "com_20.500.12622_5753"])
    # the parent community also holds a bachelor's thesis and a congress's proceedings
    assert not rf.itm_carved(ITM, ["com_20.500.12622_6890", "com_20.500.12622_5998"])
    assert not rf.itm_carved(ITM, None)
    assert not rf.itm_carved("another_endpoint_id0", ["com_20.500.12622_7"])
    sql = rf.itm_carve_sql("endpoint_id", "set_spec")
    assert "s IN ('com_20.500.12622_7', 'com_20.500.12622_6161', 'com_20.500.12622_6162')" in sql
    assert "LIKE" not in sql and sql.startswith("coalesce(")


def test_itm_front_matter_is_carved_on_its_title_only():
    # read 22 Dec 2026 from ITM's whole feed: 103 records whose first title is the issue's credits or colophon
    for t in ("Créditos", "CRÉDITOS", "Colofón", "Colophon", "COLOPHON. Interpretation of the cover",
              "Colofón. Interpretación de la portada", "  Créditos  "):
        assert rf.itm_paratext(ITM, t), t
    # an essay titled 'Colofón: ...' (70 characters), credit policies and microcredit studies are works
    for t in ("Colofón: del mondadientes prehistórico a las refinadas maneras de mesa",
              "Política de créditos académicos y flexibilización curricular",
              "Aspectos del microcrédito en su concepción original", "Créditosx", "Editorial", None, ""):
        assert not rf.itm_paratext(ITM, t), t
    # scoped to ITM's endpoint
    assert not rf.itm_paratext("another_endpoint_id0", "Créditos")
    assert rf.ITM_PARATEXT_TITLE_PATTERN.startswith("^(") and rf.ITM_PARATEXT_TITLE_PATTERN.endswith("$")


def test_first_title_is_every_repositorys_rule():
    """oxjob #1965 (from #954's ITM rule): a record that repeats dc:title takes its first usable title."""
    own = "Design and control of a buck-boost charger-discharger for DC-bus regulation in microgrids"
    # ITM, read 20 Dec 2026: [own title, 'Energies']
    assert rf.first_title([own, "Energies"], "Energies") == own
    # TCI ThaiJO, oai:so04.tci-thaijo.org:article/181958 (ZD 30634), read 21 Dec 2026: en-US first, th-TH second
    thai = "การคำนวณขนาดตัวอย่างด้วยโปรแกรมสำเร็จรูป G*Power"
    assert rf.first_title(["SAMPLE SIZE CALCULATION USING G*POWER PROGRAM", thai], thai) == \
        "SAMPLE SIZE CALCULATION USING G*POWER PROGRAM"
    # Creighton, oai:cdr.creighton.edu:10504/40325: the journal's name comes second
    assert rf.first_title(["Table of Contents 3 (Volume 33)", "Creighton Law Review"], "Creighton Law Review") == \
        "Table of Contents 3 (Volume 33)"
    # blank first values are skipped; all blank keeps the stored title
    assert rf.first_title(["", "  \n", "Real title", "Journal"], "Journal") == "Real title"
    assert rf.first_title([None, "Real title", "Journal"], "Journal") == "Real title"
    assert rf.first_title(["", " "], "Stored") == "Stored"
    # so are titles with no letter or digit (8 records read 14-20 Dec 2026)
    for junk in ("-", ".", ";", "??????? ???", "\u00a0"):
        assert rf.first_title([junk, "Urbi et orbi"], "Urbi et orbi") == "Urbi et orbi"
    # and titles under MIN_TITLE_LENGTH, for which apply_repo_policy_filters would drop the record whole
    assert rf.first_title(["渤海小考", "Bohai and Japan"], "Bohai and Japan") == "Bohai and Japan"
    assert rf.first_title(["MRSA ", "Methicillin-resistant S. aureus"], "Methicillin-resistant S. aureus") == \
        "Methicillin-resistant S. aureus"
    assert rf.first_title(["ZNIO", "1984"], "1984") == "1984"
    assert rf.first_title(["柔道競技者における後跳び", "A Study of Judo"], "A Study of Judo") == "柔道競技者における後跳び"
    # elib.bsu.by 123456789/354417 (read 21 Dec 2026): a cp1251-garbled Russian title first, a clean English one last
    garbled = "РЎРєСЂРёРЅРёРЅРі С€С‚Р°РјРјРѕРІ Aspergillus awamori"
    assert rf.first_title([garbled, "Screening of Aspergillus awamori strains"], "Screening of Aspergillus awamori strains") == \
        "Screening of Aspergillus awamori strains"
    # the pattern covers all of А-я (outside review, 21 Dec 2026: a hand-typed class missed these)
    for ru in ("Анализ данных", "Введение в анализ данных", "БИОЛОГИЯ И МЕДИЦИНА", "ИССЛЕДОВАНИЕ", "Історія України"):
        assert rf.first_title([ru.encode().decode("cp1251", "replace"), "Data analysis"], "Data analysis") == "Data analysis"
        assert rf.first_title([ru, "Data analysis"], "Data analysis") == ru
    # real Russian text is not mistaken for it
    assert rf.first_title(["Скрининг штаммов Aspergillus awamori", "Screening"], "Screening") == "Скрининг штаммов Aspergillus awamori"
    # one title (dc_titles NULL or one value) keeps the stored title
    assert rf.first_title(None, "Neurofonía: sonificación de las ondas cerebrales") == \
        "Neurofonía: sonificación de las ondas cerebrales"
    assert rf.first_title(["Only one"], "Only one") == "Only one"
    sql = rf.first_title_sql("dc_titles", "t")
    assert sql.startswith("CASE WHEN coalesce(size(dc_titles) > 1, false) ")
    assert "try_element_at(filter(dc_titles, x -> length(trim(x)) >= 5 AND x RLIKE '[\\\\p{L}\\\\p{N}]' AND NOT (x RLIKE '(Р[" in sql and sql.endswith("ELSE t END")
    assert "LIKE 'oai:" not in sql   # no feed prefix any more
