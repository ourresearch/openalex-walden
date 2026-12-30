"""Ingest policy filters for the repo streams.

Records that must never become works. Split from repo_types.py (oxjob #881) because the
vocabulary is a large, stable data asset while these rules are small and expected to change --
#881 phase 4 and the non-scholarly detector both add gates here.

Previously these lived inside Repo.py's repo_parsed() only, so repo_parsed_backfill() and
repo_parsed_irdb() -- raw CDF passthroughs -- bypassed them entirely: 20,874,419 records reached
repo_works past rules we had already agreed to, 20,872,994 of them (99.99%) from backfill.
"""

import re

import pyspark.sql.functions as F

from .heritage_feeds import HERITAGE_ENDPOINTS_TO_DELETE, HERITAGE_ENDPOINT_SETSPEC_DELETE
from .repo_types import TYPES_TO_DELETE

# Repo.py used the literal 5 inline; RepoBackfill.py had no title rule at all. Named so the two
# call sites cannot drift again.
MIN_TITLE_LENGTH = 5

# oxjob #881 round 2: whole endpoints whose records must never become works. Decided per
# endpoint against the contribution docket (works held ONLY by the endpoint, and how many are
# cited) -- the decision record with per-endpoint rationale is ENDPOINT_VERDICTS.md in the oxjob;
# sizing evidence is q81/q82. Tier A (>=90% of records carry no DOI, no author, no abstract)
# plus pt.cision.com (2b57dfbd...), EDP's Cision media-monitoring feed: press clippings behind a
# login-walled portal, blanket-typed InteractiveResource, "authors" are monitoring-account
# usernames.
ENDPOINTS_TO_DELETE = frozenset({
    "01a614fc4fa7a41b87d", "037ede0fcc87a84b5fe", "05b312337ed8746c780",
    "080dded3c8e30a1e675", "0c5211d0dbeb0177d8c", "0e90d1eb894861ae118",
    "15b936a5ee1d4645a1b", "1d16bcb60d5d5dc7c36", "215bbea87561a3ab940",
    "298981a79babf762b08", "2b57dfbd43207095dbc", "3011b5743bde16b4c5a",
    "34ee764b8e12c72f2cc", "378455584dbf2965434", "3a7d479c12b0620630f",
    "4771924336b7485fe2a", "489e064af1c2c0c5763", "51975d88bd61f005b89",
    "57a02a7d90caa0cfebe", "61e455fc63a484a2b76", "64603e8bebf27a33f12",
    "6786254ce6399a04bef", "68f8160496d4d5cc41f", "75d3ee26c800f79073d",
    "7e54e265f411a728f68", "7ec41b5c396442eee8ed", "83221bfba1246982016",
    "8b5ef34d37ce72c504a", "93e3039e515300a2b19", "94ec77bde3bf6a8b6ba",
    "977908284ce1e2da4d8", "97ba749ea9efda757bc", "9825926b46bdf50993b",
    "a2d9757da3a086efb6d", "a48b4f972ebd0480221", "a5c3f1aa83b208d36cb",
    "ac4e02c839086707b56", "ad2a6600530d1fcbc41", "ad81c5c39e8cab08e03",
    "b41b2a9570ec55cc5fe", "b488924f4e136b92266", "bb71b9a37dd16a26f17",
    "bcd317b203074ea182f", "bea6ddeca26aa91ea09", "c1bf8cf438d5520c462",
    "c83a9fca22860782238", "cc64232c0526080d0a3", "cgeek9gu5ssdw98ymjbx",
    "d35e9c456857e1eb0c1", "d5b80c5dd75cc146463", "d61f497953ea5ae0b5e",
    "db7d86c1ad782e15c55", "dd7ed831818e42d5a20", "df67293ae2e390e5731",
    "e09c0b6f22c4fbf5c45", "e4932d97855bbecf5ef", "ec6b677fc6dc330ae0d",
    "ee663efa9663af969cc", "efcc7095eda9a819ed1", "f5245d6fc6afb853e94",
    "f636af0063b01d813c2", "f7339d14c2862b00456", "f7f46bc748b76f00e5d",
    "f9aaacddd8597430f3c", "fb5960cc394837b481e", "fbee8323c69f9efc06c",
    "fc368edc6e0086c0c48", "ff62abe687c515a86f7",
    # oxjob #880 round 3 (2026-09-04, Casey): item-level digitization and periodical-issue
    # endpoints found by profiling the digit-key fan-out batch (KEY_LEDGER_PLAN.md s 9, q77/q78):
    # 86-97% of their records are folder/box scan pages, permit cards, per-sherd excavation
    # context records, pamphlet pages, newspaper and official-bulletin issues.
    "3e821e5524e99c846c7",  # Open Context (opencontext.org/oai/request): per-sherd context records
    "4cf3b25bdbf192a382e",  # Open Context duplicate endpoint (retired in the registry 2026-08-31)
    "424791a2d217cbac04a",  # Open Context (opencontext.org/oai/oai2.php)
    "33c353ac55f2fe86ca4",  # Hennepin County Library ContentDM: permit cards, yearbook pages, property records
    "56a335c85759891850c",  # Plano Public Library ContentDM (cdm15915): minutes/diary/program pages
    "2464b7588f6c599ab7c",  # Biblioteca Virtual de Andalucia: newspaper issues, graphic material, video
    "e11d60e7cd398991490",  # Biblioteca Virtual de Madrid: Boletin oficial de la provincia issues
    "d81af6bd4b339ff4510",  # Wroclaw University digital library (bibliotekacyfrowa.pl): newspaper issues, index pages, weather sheets
    "4c6759f5f7aa2e0f771",  # Baltycka Biblioteka Cyfrowa (bibliotekacyfrowa.eu): newspaper issues, museum objects, house files
})

# oxjob #881 round 2: sub-endpoint carves -- the endpoint stays, records in these setSpec
# classes go. A record is removed when ANY of its set_spec elements starts with one of the
# prefixes; records with no set_spec are kept. Gallica (oai.bnf.fr): periodical ISSUES,
# museum objects, images, sheet music, A/V and maps are removed; monographies (digitized books,
# 84% authored), manuscrits and periodiques:titres are kept.
ENDPOINT_SETSPEC_DELETE = {
    # Hispana (oai:hispana.mcu.es, Spanish heritage aggregator; oxjob #880/#881, 2026-09-03):
    # the heritage collections go -- coins, prints, manuscripts, newspaper issues, civil
    # registries (0-5% scholarly dc:type, no DOIs, uncited). The university-IR sets (gredos,
    # riunet, idus, uji, ...) and the no-setSpec bucket (carries the DOI copies) are kept.
    "0ef9aa4cd18142685bb": (
        "eseceres", "bdmmadrid", "gal2", "iaph", "laguna", "hdmurcia", "bvdefensa", "simurg",
        "bancoespana", "digicarmel", "jable", "bdcomunidadmadrid", "ciconia", "ccbae",
        "historico_valencia",
    ),
    "b6f3a90f96528af2baa": (
        "gallica:typedoc:periodiques:fascicules",
        "gallica:typedoc:objets",
        "gallica:typedoc:images",
        "gallica:typedoc:partitions",
        "gallica:typedoc:audio",
        "gallica:typedoc:videos",
        "gallica:typedoc:cartes",
    ),
    # oxjob #880 round 3 (2026-09-04): newspaper-issue and image sets on otherwise-kept endpoints.
    # Galiciana: the hemeroteca (newspaper issues; 'hemeroteca' also covers 'hemeroteca_1') and
    # the objdigitales set go; the 'duplicados' set (digitized books, bookParts) stays.
    "82fda151e563b16f718": ("hemeroteca", "objdigitales"),
    # University of Hawaii eVols: Austin's Hawaiian Weekly, Marianas Variety, Honolulu Weekly issues.
    "00eb30b3c421604fb0a": ("com_10524_22", "com_10524_48717", "com_10524_55438"),
    # Murray State Digital Commons: four newspaper title sets + the image collection.
    "257ceb94a3e9008c0fd": ("publication:mlt", "publication:dm", "publication:tn", "publication:tml",
                            "publication:digital_coll"),
    # Ball State: student and local newspaper issues.
    "1d1d13c412643d1f98b": ("BSUDlyNws", "PostDemNews", "GrnRchOrNgh"),
    # UNH Scholars: The New Hampshire student paper issues + aerial photograph frames.
    "7bc56f87fb0e7f4ae9b": ("publication:tnh_archive", "publication:aerial"),
    # Portal to Texas History: the CAH map-sheet partner set.
    "4c3c0d4c422b7f8c3fc": ("partner:CAH",),
    # Duquesne Scholarship Collection (dsc.duq.edu, Digital Commons; oxjob #2306, ZD 29576, 9 Dec 2026): a new
    # endpoint, registered whole like every Digital Commons feed, with the heritage sets its holder already split
    # off carved per the 6 Nov heritage ruling (#1647). Read whole on 9 Dec: 17,645 records, 3,295 carved here,
    # 14,350 kept (faculty articles, ETDs, the law, phenomenology and Spiritan journals). Records carry their parent
    # collections' sets too, so a prefix here never names a parent that holds a kept journal (spiritan-collection,
    # law, dcli-special stay).
    "br61ggwmw4netdhyyxsi": (
        # university and law-school archives, photographs, video, exhibits, event pamphlets
        "publication:archives", "publication:university-archives", "publication:rotc", "publication:dcli-archives",
        "publication:jfk-", "publication:sacred-music", "publication:organ-", "publication:exhibit-",
        "publication:wis-outreach-gallery", "publication:law-misc-pamphlets",
        # oral histories
        "publication:oral-history", "publication:vohp", "publication:sohp", "publication:duoph",
        # newsletters and house magazines
        "publication:tempo", "publication:creativenonfiction-icymi", "publication:cssp-",
        "publication:spiritan-news-", "publication:id-animauna", "publication:cor-unum", "publication:spiritan-tc",
        # the Spiritan congregation's archive: historical documents (Spiritana Monumenta Historica, Angola), rules
        # and constitutions, general chapter documents, superiors general's reports. Kept: the Libermann collection
        # (studies of the founder) and the Spiritan Memorial books.
        "publication:spiritana-monumenta-historica", "publication:angolavol",
        "publication:spiritan-rc", "publication:spiritan-rlcd", "publication:spiritan-gc", "publication:spiritan-gr",
    ),
    # IRIS - University of Naples Federico II (iris.unina.it/oai/request; oxjob #4335, ZD 31655, 30 Dec 2026): a new
    # endpoint (id fixed before the registry write), registered whole like every IRIS feed. IRIS files each record in
    # one type collection (col_11588_<n>) under its type community; these collections hold activities, roles and design
    # objects, not works (D4, RULINGS s 3, 15 Nov: "non-works (talks, projects)"), and grow every year, so they are
    # carved here rather than denylisted once. 8.01-8.09, about 58,000 of the feed's 388,539 records on 30 Dec: session
    # chairs, conference and seminar talks, research contracts, conferences organised, board and editorial-board seats,
    # funded projects, journals a department publishes. 5.x: compositions (urban plans), drawings, performances,
    # exhibitions, design-competition entries, artefacts, art prototypes, architectural projects. Kept: 8.10 doctoral
    # theses, 5.03 design, 5.06-5.07 exhibition catalogues and their chapters, 5.11 maps, 5.12 databases, 5.13 software,
    # 5.14 other, and every 1-4, 6 and 7 collection. Full collection ids: '_' is a LIKE wildcard and the match is a
    # prefix, but every UNINA set id is 6 digits after 11588_ (ListSets, 30 Dec), so none is a prefix of another.
    "fzhy0ee0cpz1bylamb9o": (
        "col_11588_611448",  # 8.01 Chairman di Sessioni di Convegni Internazionali
        "col_11588_611449",  # 8.02 Comunicazioni a Convegni o Seminari
        "col_11588_611450",  # 8.03 Convenzioni e contratti di ricerca di Enti Pubblici/Privati
        "col_11588_611451",  # 8.04 Convegni organizzati dalla struttura
        "col_11588_611452",  # 8.05 Partecipazione a Consigli Scientifici/Direttivi
        "col_11588_611453",  # 8.06 Partecipazione a Editorial Board di riviste scientifiche
        "col_11588_611454",  # 8.07 Progetti di Ricerca Finanziati
        "col_11588_611455",  # 8.08 Pubblicazione diretta di rivista da parte della Struttura
        "col_11588_611456",  # 8.09 Seminari tenuti presso l'Ateneo
        "col_11588_611431",  # 5.01 Composizione
        "col_11588_611432",  # 5.02 Disegno
        "col_11588_611434",  # 5.04 Performance
        "col_11588_611435",  # 5.05 Esposizione
        "col_11588_611438",  # 5.08 Concorsi di Progettazione
        "col_11588_611439",  # 5.09 Manufatto
        "col_11588_611440",  # 5.10 Prototipo d'arte e relativi progetti
        "col_11588_611445",  # 5.15 Progetto Architettonico
    ),
}


# oxjob #880 round 3b (2026-09-05): the INVERSE of ENDPOINT_SETSPEC_DELETE -- for these endpoints a
# record is removed UNLESS its setSpec is on the keep list. Use it when an endpoint is a digitization
# platform with a thin scholarly tail: listing the junk sets would mean any set the repository adds
# later defaults to "keep", which is the wrong prior here.
#
# A record with NO setSpec is REMOVED on a keep-list endpoint (the opposite of the delete list, where
# a missing setSpec is kept). Safe for UNC: all 1,381,527 records carry exactly one setSpec.
#
# UNC Wilson Library (dc.lib.unc.edu) was a whole-endpoint denial on 2026-09-04 and that was too broad:
# 71 of the 102 cited works deleted that night were the *Journal of the North Carolina Academy of
# Science* (`jncas`, 208 citations), hosted on the same OAI endpoint as 1.38M folder/box/audiocassette
# scans. 64 of its 72 sets are 90-100% item-level with no authors; the keep list is the bibliographic
# tail (9,076 records, 0.66%): the journal, the health-history monographs, the Rare Book Room, the
# Minipage news articles, Vesalius, the Bunker manuscripts, the Attic vase corpus.
# NOT kept, deliberately: `sohp` (7,918 Southern Oral History Program interviews titled `A-0001` --
# authored but degenerate-titled), `powell`/`unctshirts`/`vir_museum`/`keepsakes` (advertisements,
# t-shirts, museum objects).
#
# Creighton Digital Repository (cdr.creighton.edu, DSpace 9; oxjob #1822, Casey 2026-11-02): 113,805
# records, ~90% devotions, archives, Law Library legal documents, fable books, letters and images. The
# daily "Daily Reflections" and "Weekly Guides for Daily Prayer" records merged by title into works of up
# to 901 copies. Kept: theses, the nursing / OT / medicine / pharmacy communities, law faculty papers
# (4,551 records). NOT kept yet: Research and Scholarship (com_10504_55724), the Kripke Center
# (com_10504_64275) and the law journals -- their oai_dc carries the journal name as a second dc:title
# and Spark keeps the LAST one, so ~6,100 works were titled "Creighton Law Review" and the like. They
# come back with the parser fix that keeps the first dc:title.
ENDPOINT_SETSPEC_KEEP = {
    "7ccc21dda876bd4e680": (
        "jncas", "nchh", "dmisc", "rbr", "vesalius", "minipage", "bunkers", "attic",
    ),
    "rxkj05pw3utbma6mcx1n": (
        "com_10504_16", "com_10504_113922", "com_10504_21296", "com_10504_21304", "com_10504_21305",
        "com_10504_68393", "com_10504_53", "com_10504_17", "com_10504_15906", "col_10504_154071",
    ),
}


# oxjob #1311: Cairn.info deposits every book's paratext as its own OAI record -- "Pages de
# début", "Pages de fin", "Bibliographie", "Index", "Remerciements", the preface -- with the book's
# author on it. The record clears MIN_TITLE_LENGTH, mints as a work, and its title_author key
# ("bibliographie_durand;g") joins the same author's bibliographies from DIFFERENT books into one
# work (#1301 finding 2: 10% of one night's repo admissions; all 7 of 200 wrong title_author merges).
# Cairn sends no raw_native_type and its setSpec is the collection code (A999_HAR_ETAF, DUNOD_HC),
# so the title is the only signal. Whole-endpoint sizing (2026-09-22): 141,364 records on the two
# Cairn endpoints, 126,118 holding a work, 11,171 title_author-resolved; 4.9% of the last 30
# nights' Cairn admissions. Scoped to Cairn on purpose: the same headings are 1.76M Crossref records
# ("Index", "Front Matter", "Preface") and ~250K on other repositories, a policy question of their
# own, not this rule's.
#
# Matching is on a FOLDED title -- lower(trim()), whitespace collapsed, accents mapped through
# translate() (Spark has no unaccent) -- because Cairn's forms vary: "Préface" / "Preface" /
# "Préfacé", "Avant-propos" / "Avant-Propos" / "AVANT-PROPOS". PARATEXT_TITLES is the exact set of
# folded headings; PARATEXT_TITLE_PATTERNS covers their structured long tail ("Index des noms de
# lieux", "Liste des sigles et acronymes", "Préface à l'édition française", "Annexe 3") and is
# capped at PARATEXT_PATTERN_MAX_LEN characters so a titled appendix ("Annexe 2. Grille
# d'évaluation ...") or a bibliographic article is never claimed. NOT included, deliberately:
# "Introduction", "Conclusion", "Présentation", "Éditorial", "Prologue", "Épilogue" -- authored
# chapters and issue introductions that happen to share a heading (their title-key merges are
# MapWorkIds' problem, not an ingest deletion). is_paratext_title() is the pure-Python mirror of
# the Spark predicate; the tests run it over every distinct title the two endpoints admitted in
# the 30 nights before 2026-09-22 (tests/fixtures/oxjob1311_cairn_titles.json).
ENDPOINT_PARATEXT_TITLE_DELETE = frozenset({
    "asswjsx35xuxkrfsyfwn",  # Cairn.info (live harvest; 1.28M records, 550K admitted 2026-09-20/21)
    "saf6vuotbas9qzkypz6j",  # Cairn.info (older endpoint on the same source; 298K records)
})

# translate() pairs: accented Latin letters Cairn uses -> base letter. Same length, same order,
# so str.translate and Spark translate() fold identically.
PARATEXT_FOLD_FROM = "àâäáãåéèêëíìîïóòôöõúùûüçñýÿœæ"
PARATEXT_FOLD_TO = "aaaaaaeeeeiiiiooooouuuucnyyoa"
PARATEXT_PATTERN_MAX_LEN = 60

PARATEXT_TITLES = frozenset({
    # covers and whole front / back matter blocks
    "pages de debut", "pages de fin", "paginas iniciales", "paginas finales", "front matter",
    "back matter", "page de titre", "pages liminaires", "couverture", "sommaire",
    "table des matieres", "table", "contents",
    # bibliographies and reference lists
    "bibliographie", "bibliography", "references", "references bibliographiques",
    "reperes bibliographiques", "orientation bibliographique", "orientations bibliographiques",
    "indications bibliographiques", "bibliographie generale", "bibliographie selective",
    "bibliographie indicative", "bibliographie complementaire", "bibliographie sommaire",
    "bibliographie critique", "bibliographie succincte", "bibliographie thematique",
    "bibliographie courante", "bibliographie et sitographie", "bibliographie et webographie",
    "sources et bibliographie", "notes bibliographiques", "note bibliographique",
    "notices bibliographiques", "elements de bibliographie", "elements bibliographiques",
    "selection bibliographique", "conseils bibliographiques", "lectures bibliographiques",
    "sources", "sitographie", "webographie", "filmographie", "discographie",
    # indexes
    "index", "index nominum", "index rerum", "index alphabetique", "index general",
    "index thematique", "index analytique", "index geographique", "index terminologique",
    # contributor lists
    "les auteurs", "auteurs", "liste des auteurs", "presentation des auteurs",
    "les contributeurs", "contributeurs", "liste des contributeurs", "liste des collaborateurs",
    "a propos des auteurs", "biographie des auteurs", "biographies des auteurs",
    "notices biographiques des auteurs", "notes sur les auteurs", "notice sur les auteurs",
    "les auteurs et autrices", "auteurs et autrices", "ont collabore a ce numero",
    "ont participe a ce numero",
    # glossaries and abbreviation tables
    "glossaire", "lexique", "abreviations", "abbreviations", "sigles", "acronymes",
    "liste des abreviations", "liste des sigles", "liste des acronymes", "sigles et abreviations",
    "sigles et acronymes", "abreviations et sigles", "abreviations et acronymes",
    "principales abreviations", "liste des principales abreviations",
    "liste des sigles et abreviations", "liste des sigles et acronymes", "liste des sigles utilises",
    "table des abreviations", "table des sigles", "table des sigles et abreviations",
    "repertoire des sigles",
    # annexes, notes, lists of figures, credits
    "annexe", "annexes", "notes", "table des illustrations", "liste des illustrations",
    "liste des figures", "liste des tableaux", "table des figures", "table des tableaux",
    "liste des cartes", "table des cartes", "credits", "credits photographiques",
    "credits iconographiques", "copyright", "errata", "erratum",
    # thanks, chronologies, notices
    "remerciements", "chronologie", "chronologies", "chronologie sommaire",
    "reperes chronologiques", "avertissement",
    # prefatory paratext (not the authored "introduction" / "conclusion" / "presentation")
    "preface", "prefaces", "avant-propos", "postface", "foreword",
})

# Java regexes applied to the folded title (through Column.rlike, a literal -- never interpolated
# into a SQL string, so no backslash rule applies; kept backslash-free anyway, like #1000).
PARATEXT_TITLE_PATTERNS = (
    r"^annexe [0-9ivxl]+$",
    r"^index (des|du|de la|de l'|de) [a-z' -]+$",
    r"^(bibliographie|references|reperes|orientations?|indications|elements|selection|complements|notes?|notices?) [a-z' -]*bibliographi[a-z]*$",
    r"^bibliographie [a-z' -]+$",
    r"^(liste|table|tableau|repertoire) des (sigles|abreviations|acronymes|auteurs|contributeurs|collaborateurs|figures|tableaux|illustrations|cartes|encadres|graphiques|schemas|planches|matieres|documents)( [a-z' -]+)?$",
    r"^(preface|avant-propos|postface|prefaces) (a|de|pour|du) ",
    r"^(pages|paginas) (de debut|de fin|iniciales|finales)$",
    r"^(les auteurs|auteurs|presentation des auteurs|a propos des auteurs|notices? sur les auteurs)( de ce numero| du numero| du dossier)?$",
)
_PARATEXT_RX = tuple(re.compile(p) for p in PARATEXT_TITLE_PATTERNS)
_PARATEXT_TR = str.maketrans(PARATEXT_FOLD_FROM, PARATEXT_FOLD_TO)


def fold_title(title):
    """lower(trim()), whitespace collapsed, accents folded -- the key both sides match on."""
    if title is None:
        return None
    return re.sub(r"[ \t\r\n]+", " ", title.strip().lower()).translate(_PARATEXT_TR)


def is_paratext_title(title):
    """Pure-Python mirror of the Spark predicate in apply_endpoint_filters (oxjob #1311)."""
    folded = fold_title(title)
    if not folded:
        return False
    if folded in PARATEXT_TITLES:
        return True
    if len(folded) > PARATEXT_PATTERN_MAX_LEN:
        return False
    return any(rx.search(folded) for rx in _PARATEXT_RX)


def _folded_title_col(title_col):
    return F.translate(
        F.regexp_replace(F.lower(F.trim(F.col(title_col))), "[ \t\r\n]+", " "),
        PARATEXT_FOLD_FROM, PARATEXT_FOLD_TO)


# oxjob #1000: figshare mirrors publishers' supplementary material -- tables (.t001), figures
# (.g001) and supporting-information files (.s001) -- under the PUBLISHER's component DOI
# (10.1371/journal.pone.0274801.s001). Crossref deliberately excludes type=component
# (Crossref.py unallowed_types) and the repo pipeline re-minted 2.7M of them as works, every one
# carrying an OA colour. Scoped to the figshare OAI endpoint on purpose: the suffix alone matches
# 25,612 real works elsewhere (10.1198/tech.2005.s303, Technometrics, 18K cites; OJS galley DOIs
# ...1385.g599), while figshare's own DOIs (10.6084/m9.figshare.*) never have this shape, so the
# rule cannot touch figshare's native deposits. Where the suffix DOI belongs to a real
# Crossref-located work (24 cases) only the figshare LOCATION is lost; the work survives.
# Written as a bracket class, not a backslash escape: this regex is interpolated into a SQL
# string literal, where '\.' would be unescaped to a bare '.' and match any character.
COMPONENT_DOI_SUFFIX = "[.](s|t|g)[0-9]{3}$"
COMPONENT_CARVE_NATIVE_ID_PREFIXES = ("oai:figshare.com",)


def sql_string_literal(value):
    """A Spark SQL string literal for value. Backslash and single quote are escaped: with
    spark.sql.parser.escapedStringLiterals off (the default), backslash is the escape character."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def heritage_set_keys():
    """'endpoint_id|setSpec' keys of HERITAGE_ENDPOINT_SETSPEC_DELETE, sorted (oxjob #1647)."""
    return sorted(f"{ep}|{s}" for ep, sets in HERITAGE_ENDPOINT_SETSPEC_DELETE.items() for s in sets)


def heritage_set_carve(endpoint_col="endpoint_id", set_spec_col="set_spec"):
    """Column: the record carries a listed heritage setSpec of its own endpoint (oxjob #1647).

    One IN over 'endpoint|setSpec' keys (the optimizer turns a long literal IN into a hash-set lookup), gated on the
    endpoint so records of other endpoints never evaluate the lambda. SQL-side lambda, as for the prefix carves."""
    keys = heritage_set_keys()
    if not keys:
        return F.lit(False)
    in_list = ", ".join(sql_string_literal(k) for k in keys)
    return F.col(endpoint_col).isin(*sorted(HERITAGE_ENDPOINT_SETSPEC_DELETE)) & F.expr(
        f"exists(coalesce({set_spec_col}, array()), s -> concat({endpoint_col}, '|', s) IN ({in_list}))")


# oxjob #954 (ZD 29250, 19 Dec 2026): KUG Phaidra, the University of Music and Performing Arts Graz (phaidra.kug.ac.at,
# source S7407052003). Its OAI sets are resource types, and its 'text' set (9,917 records, walked whole 19 Dec) mixes
# 3,495 theses, student project reports and typed publications with ~6,400 scores, parts, music manuscripts, scanned
# prints and letters (the 6 Nov 2026 heritage rule's material), so no setSpec carve separates them. These rules read
# the record itself, scoped to the feed's OAI ids (native_id prefix), and are applied in Repo.py's parse_repo_records:
#   - keep a record only when a dc:type or dc:description marks it as a thesis, a project report or a typed publication
#     (kug_phaidra_class() below; the 9,917 records: thesis 3,010, publication 486, report 35, dropped 6,386);
#   - a thesis or project report gets a canonical 'thesis' / 'report' first in its dc:type list, because Phaidra's own
#     strings ("master's Dissertation", "Diploma Dissertation", "baccalaureate Dissertation") are in neither type map and
#     770 theses carry only 'Text' (they would read as articles);
#   - a record with no dc:date takes the year that closes a line of its dc:description ("Masterarbeit, Universität für
#     Musik und darstellende Kunst Graz, 2026"): 3,003 of the 3,006 typed theses have no dc:date. Of the 3,531 kept,
#     3,126 take a year this way, 335 have a dc:date, 70 have neither.
# Dry run 19 Dec 2026 on the warehouse (the three expressions exactly as Repo.py builds them, over the 9,917 records and
# off-feed controls): Spark and the Python mirrors agree on every record; repo_works and repo_items held 0 records of the
# feed, so no existing work changes. Revert: drop the three calls in Repo.py (and these constants).
# Patterns are applied to lower(value); plain Java/Python regexes, backslash-free, identical in both.
KUG_PHAIDRA_NATIVE_ID_PREFIX = "oai:phaidra.kug.ac.at:"
KUG_THESIS_TYPE_PATTERN = (
    "(dissertation|thes[ie]s|masterarbeit|diplomarbeit|bachelorarbeit|bakkalaureat|magisterarbeit|hochschulschrift"
    "|^tesi( |$))")
KUG_PUBLICATION_TYPE_PATTERN = (
    "^(book part|journal article|report|book|review|article|conference object|working paper|bericht|buch|libro"
    "|konferenzveröffentlichung|zeitschriftenartikel|wissenschaftlicher artikel|articolo|lecture|magazine article"
    "|arbeitspapier)")
KUG_THESIS_DESCRIPTION_PATTERN = (
    "(masterarb|magisterarb|mag[.]-arb|diplomarb|dipl[.]-arb|bakkalaureatsarb|bachelorarb|dissertation"
    "|(^|[^a-z])diss[.]|masterstudium|doktorarb|habilitation|prüfungsarb)")
KUG_PROJECT_DESCRIPTION_PATTERN = "toningenieur"
# the year that closes a line ("..., Graz, 2026\nMasterstudium; Gesang"; "Toningenieurprojekt\n6.9.2018"), not a run of
# digits (an ISBN's tail); group 2 is the year. (?m): $ ends each line, in Java and Python alike.
KUG_YEAR_AT_END_PATTERN = "(?m)(^|[^0-9])((19|20)[0-9]{2})[^0-9a-z]*$"
_KUG_PATTERNS = {
    "thesis_type": KUG_THESIS_TYPE_PATTERN, "publication_type": KUG_PUBLICATION_TYPE_PATTERN,
    "thesis_desc": KUG_THESIS_DESCRIPTION_PATTERN, "project_desc": KUG_PROJECT_DESCRIPTION_PATTERN,
    "year": KUG_YEAR_AT_END_PATTERN}


def _any_match(key, values):
    return any(v is not None and re.search(_KUG_PATTERNS[key], v.strip().lower()) for v in (values or []))


def kug_phaidra_class(native_id, dc_types, dc_descriptions):
    """Pure-Python mirror of the Spark rules (oxjob #954): None off the feed; else 'publication', 'thesis', 'report'
    (a project report) or 'drop'. A typed publication keeps its own type; a thesis wins over a project report."""
    if native_id is None or not native_id.startswith(KUG_PHAIDRA_NATIVE_ID_PREFIX):
        return None
    if _any_match("publication_type", dc_types):
        return "publication"
    if _any_match("thesis_type", dc_types) or _any_match("thesis_desc", dc_descriptions):
        return "thesis"
    if _any_match("project_desc", dc_descriptions):
        return "report"
    return "drop"


def kug_phaidra_fallback_years(native_id, dc_dates, dc_descriptions):
    """Pure-Python mirror of kug_phaidra_year_sql: per dc:description value, the first year that closes a line, on a
    feed record with no dc:date; [] otherwise. Repo.py takes the earliest parseable value, as for dc:date."""
    if native_id is None or not native_id.startswith(KUG_PHAIDRA_NATIVE_ID_PREFIX) or dc_dates:
        return []
    out = []
    for v in dc_descriptions or []:
        m = re.search(_KUG_PATTERNS["year"], v.lower()) if v is not None else None
        if m:
            out.append(m.group(2))
    return out


def _kug_exists_sql(array_sql, pattern):
    return (f"exists(coalesce({array_sql}, CAST(array() AS ARRAY<STRING>)), "
            f"x -> coalesce(lower(trim(x)) RLIKE {sql_string_literal(pattern)}, false))")


def _kug_on_feed_sql(native_id_sql):
    return f"coalesce({native_id_sql} LIKE {sql_string_literal(KUG_PHAIDRA_NATIVE_ID_PREFIX + '%')}, false)"


def kug_phaidra_drop_sql(native_id_sql, types_sql, descriptions_sql):
    """SQL boolean: a KUG Phaidra record that is no thesis, project report or typed publication (never NULL)."""
    keep = " OR ".join([
        _kug_exists_sql(types_sql, KUG_PUBLICATION_TYPE_PATTERN),
        _kug_exists_sql(types_sql, KUG_THESIS_TYPE_PATTERN),
        _kug_exists_sql(descriptions_sql, KUG_THESIS_DESCRIPTION_PATTERN),
        _kug_exists_sql(descriptions_sql, KUG_PROJECT_DESCRIPTION_PATTERN),
    ])
    return f"({_kug_on_feed_sql(native_id_sql)} AND NOT ({keep}))"


def kug_phaidra_types_sql(native_id_sql, types_sql, descriptions_sql):
    """SQL array<string>: the record's dc:type list, with 'thesis' or 'report' put first on a KUG thesis or project
    report that is not a typed publication (kug_phaidra_class); every other record's list unchanged."""
    on_feed = _kug_on_feed_sql(native_id_sql)
    pub = _kug_exists_sql(types_sql, KUG_PUBLICATION_TYPE_PATTERN)
    thesis = (f"({_kug_exists_sql(types_sql, KUG_THESIS_TYPE_PATTERN)} OR "
              f"{_kug_exists_sql(descriptions_sql, KUG_THESIS_DESCRIPTION_PATTERN)})")
    project = _kug_exists_sql(descriptions_sql, KUG_PROJECT_DESCRIPTION_PATTERN)
    base = f"coalesce({types_sql}, CAST(array() AS ARRAY<STRING>))"
    return (f"CASE WHEN {on_feed} AND NOT {pub} AND {thesis} THEN concat(array('thesis'), {base}) "
            f"WHEN {on_feed} AND NOT {pub} AND {project} THEN concat(array('report'), {base}) "
            f"ELSE {types_sql} END")


def kug_phaidra_year_sql(native_id_sql, dates_sql, descriptions_sql):
    """SQL array<string>: on a KUG record with no dc:date, the first year that closes a line of each dc:description
    value; else empty. Joined to dc:date in Repo.py's published_date (the Padua rule's slot)."""
    pat = sql_string_literal(KUG_YEAR_AT_END_PATTERN)
    return (f"CASE WHEN {_kug_on_feed_sql(native_id_sql)} "
            f"AND size(coalesce({dates_sql}, CAST(array() AS ARRAY<STRING>))) = 0 "
            f"THEN transform(filter(coalesce({descriptions_sql}, CAST(array() AS ARRAY<STRING>)), "
            f"x -> coalesce(lower(x) RLIKE {pat}, false)), x -> regexp_extract(lower(x), {pat}, 2)) "
            f"ELSE CAST(array() AS ARRAY<STRING>) END")



# --- oxjob #954 (ZD 29250): Repositorio Institucional ITM (S7407162664, endpoint pscnledn16po3sgcz5mc) ----------------
# Two rules for one feed, registered 19 Dec 2026 and paused before its first harvest: no table holds a record of it, so
# neither rule changes a work today. Read 20 Dec 2026 (the whole feed, 5,945 records, and ListRecords per set).
# 1. Communities that hold no scholarly work: Podcast (com_20.500.12622_7, 204 audio episodes), Políticas y lineamientos
#    ITM (com_20.500.12622_6161, 19 institutional policies) and Memoria Institucional (com_20.500.12622_6162, 9 laws,
#    manuals and an FAQ). EXACT setSpec match: '_' is a LIKE wildcard, and com_20.500.12622_7 is a prefix of
#    com_20.500.12622_7952 (a book). Their parent Información Institucional (com_20.500.12622_5998) stays: it also
#    holds a bachelor's thesis, a congress's proceedings and exhibition catalogues.
# 2. ITM sends the item's own title first and, on 3,818 of its records, a second one after it: the journal or
#    proceedings it appeared in ('Espacios', 'Lecture Notes in Computer Science', 'IFMBE Proceedings') or a
#    translation. The stored dc:title is the last value (oxjob #3361), so 979 DOI-less records would mint titled with
#    their journal's name. Repo.py gives this feed's records their first title (first_title_sql); since oxjob #1965
#    that is every repository's rule, so ITM needs no prefix of its own.
# Revert: drop ITM_ENDPOINT_ID's carve in apply_endpoint_filters (the first-title rule's revert is under first_title).
ITM_ENDPOINT_ID = "pscnledn16po3sgcz5mc"
ITM_SETSPEC_DELETE_EXACT = ("com_20.500.12622_7", "com_20.500.12622_6161", "com_20.500.12622_6162")


def itm_carved(endpoint_id, set_specs):
    """Pure-Python mirror of the ITM carve in apply_endpoint_filters (oxjob #954)."""
    return endpoint_id == ITM_ENDPOINT_ID and any(s in ITM_SETSPEC_DELETE_EXACT for s in (set_specs or []))


def itm_carve_sql(endpoint_sql, set_spec_sql):
    """SQL boolean, never NULL: an ITM record in one of its non-work communities, exact setSpec match."""
    listed = ", ".join(sql_string_literal(x) for x in ITM_SETSPEC_DELETE_EXACT)
    return (f"coalesce({endpoint_sql} = {sql_string_literal(ITM_ENDPOINT_ID)} "
            f"AND exists(coalesce({set_spec_sql}, CAST(array() AS ARRAY<STRING>)), s -> s IN ({listed})), false)")


# 3. (22 Dec 2026) The front matter of ITM's journals (TecnoLógicas, Trilogía), deposited issue by issue as articles:
#    'Créditos' (79), 'Colofón' / 'Colophon' (20), 'Colofón. Interpretación de la portada' (4): 103 of 5,554 records.
#    Folded title (_folded_title_col) starts with one of these words, then nothing or punctuation, at most
#    PARATEXT_PATTERN_MAX_LEN characters: 'Colofón: del mondadientes prehistórico a las refinadas maneras de mesa' (an
#    essay, 70) stays, as do 'Política de créditos académicos...' and every 'microcrédito' title.
#    Revert: drop the itm_paratext_sql term in apply_endpoint_filters.
ITM_PARATEXT_TITLE_PATTERN = r"^(creditos|colofon|colophon)([ .:,;-].*)?$"


def itm_paratext(endpoint_id, title):
    """Pure-Python mirror of the ITM front-matter carve in apply_endpoint_filters (oxjob #954)."""
    folded = fold_title(title)
    return (endpoint_id == ITM_ENDPOINT_ID and bool(folded) and len(folded) <= PARATEXT_PATTERN_MAX_LEN
            and re.search(ITM_PARATEXT_TITLE_PATTERN, folded) is not None)


# --- oxjob #1965: a repository record that repeats dc:title takes its FIRST usable title ---------------------------------
# Dublin Core sends the item's own title first; a later dc:title is the journal or series it appeared in ('Creighton
# Law Review', 'Espacios', 'The Texas Health Journal'), a translation (JKU's 'Freie Titelübersetzung', the English or
# Thai half of a bilingual OJS record) or a reading (a Japanese title's katakana). The XML reader keeps the LAST one in
# the stored dc:title, so ~6% of repository records served a journal name or a translation as their title. Records
# read since oxjob #3361 (14 Dec 2026) keep every title, in order, in dc_titles (NULL when there is one); older records
# get them from a RepoReparse of their raw files. Started per feed for ITM (oxjob #954); now every repository's rule.
# Measured before the push (#1965, 21 Dec 2026): of repo_items rows read 14-20 Dec with 2+ titles (625k), 93% have a
# first title other than the stored one: ~30k-120k records a day on 520-1,070 endpoints. The last title was one series or
# journal name shared by 5+ records on 12,068 of them; the first title is shared so on 2,728, nearly all real titles (CTU
# Prague's 'Rodinný dům' theses). A record keeps the work it is pinned to.
# Revert: git revert the #1965 commit, which puts the ITM-only rule back. Records parsed meanwhile keep their first title, and
# new ones the work it bound them to, until a RepoReparse sends them again (Delta history of repo_items finds them:
# ingested_at since the push, size(dc_titles) > 1).
# Usable: MIN_TITLE_LENGTH characters or more, since apply_repo_policy_filters drops a record with a shorter title whole
# (infocom.co.jp's '渤海小考' before 'Bohai and Japan, friendship'; ~300 rows that week), and holds a letter or a digit
# (8 records send '-', '.', ';' or a row of question marks first).
TITLE_HAS_TEXT_PATTERN = r"[\p{L}\p{N}]"
# A title in Cyrillic UTF-8 read as cp1251 ('РЎРєСЂРёРЅРёРЅРі', 'РљР°РєРѕР№'): three such pairs in a row never occur in real
# text. Belarusian State University's feed (elib.bsu.by, endpoint 7b72e2ee20e0f8b50e7) sends its Russian title so, first,
# and a clean English title last: 741 of the 743 changed records of 14-21 Dec whose first title is garbled and last is not.
# text_clean.repair_mojibake doesn't repair this kind, so such a title is skipped and the next one is taken.
# UTF-8 writes А-я as bytes D0 80-BF and D1 80-9F, which cp1251 shows as Р or С and one more character: the classes come
# from the codec itself (cp1251 has no byte 98, which arrives as U+0098, U+FFFD or nothing).
_CP1251_SECOND = {lead: "".join(bytes([b]).decode("cp1251", "ignore") for b in range(0x80, end)) + "\u0098\ufffd"
                  for lead, end in (("Р", 0xC0), ("С", 0xA0))}
CP1251_MOJIBAKE_PATTERN = "(" + "|".join(f"{lead}[{second}]" for lead, second in _CP1251_SECOND.items()) + "){3,}"


def _usable_title(t):
    # str.isalnum is Unicode categories L* and N*, as TITLE_HAS_TEXT_PATTERN is in Java
    return (t is not None and len(t.strip(" ")) >= MIN_TITLE_LENGTH and any(c.isalnum() for c in t)
            and re.search(CP1251_MOJIBAKE_PATTERN, t) is None)


def first_title(dc_titles, title):
    """Pure-Python mirror of first_title_sql: the first usable (_usable_title) of a repeated dc:title,
    else title (the stored one)."""
    if dc_titles and len(dc_titles) > 1:
        for t in dc_titles:
            if _usable_title(t):
                return t
    return title


def first_title_sql(dc_titles_sql, title_sql):
    """SQL string: the first usable (_usable_title) value of dc_titles when the record repeats dc:title
    (dc_titles is NULL when there is one value or none), else title_sql (the stored dc:title, the last value)."""
    has_text = sql_string_literal(TITLE_HAS_TEXT_PATTERN)
    mojibake = sql_string_literal(CP1251_MOJIBAKE_PATTERN)
    return (f"CASE WHEN coalesce(size({dc_titles_sql}) > 1, false) "
            f"THEN coalesce(try_element_at(filter({dc_titles_sql}, x -> length(trim(x)) >= {MIN_TITLE_LENGTH} "
            f"AND x RLIKE {has_text} AND NOT (x RLIKE {mojibake})), 1), {title_sql}) ELSE {title_sql} END")

def apply_repo_policy_filters(df, title_col="title", type_col="raw_native_type",
                              native_id_col="native_id", keep_when=None):
    """Drop records that must never become works, for EVERY repo stream.

    Three rules, previously implemented only inside Repo.py's repo_parsed() and therefore
    bypassed entirely by repo_parsed_backfill() and repo_parsed_irdb(), which are raw CDF
    passthroughs (oxjob #881):

      1. raw_native_type on TYPES_TO_DELETE  -- object formats, not works
      2. null raw_native_type from archive.org -- untyped archive.org items
      3. title shorter than MIN_TITLE_LENGTH -- nothing to key a work on

    Idempotent, so it is safe to call early (per stream, to keep intermediate tables lean) and
    again on the union (to catch every stream). Call it on the union at minimum -- that is the
    only place all three streams are covered.

    keep_when: a Column that forces a row to be RETAINED regardless of the rules. This exists for
    delete events (oxjob #881): a CDF delete carries the pre-image of the row being removed, so a
    junk record's delete event fails these very rules and would be dropped -- meaning the deletion
    silently never propagates. Deletes must bypass every filter between the source and
    apply_changes, or they do nothing.
    """
    passes_policy = (
        (
            (~F.col(type_col).isNull() & ~F.lower(F.col(type_col)).isin(TYPES_TO_DELETE))
            |
            (F.col(type_col).isNull() & ~F.col(native_id_col).startswith("oai:archive.org"))
        )
        & F.col(title_col).isNotNull()
        & (F.length(F.trim(F.col(title_col))) >= MIN_TITLE_LENGTH)
    )
    if keep_when is not None:
        passes_policy = keep_when | passes_policy
    return df.filter(passes_policy)


def apply_endpoint_filters(df, endpoint_col="endpoint_id", set_spec_col="set_spec",
                           native_id_col="native_id", ids_col="ids", title_col="title",
                           keep_when=None):
    """Drop records from denylisted endpoints and carved setSpec classes (oxjob #881 round 2).

    Call on the union in repo_enriched(), where every stream carries endpoint_id and set_spec.
    NOT folded into apply_repo_policy_filters because that one also runs inside repo_parsed(),
    before the repository_id -> endpoint_id rename.

    A NULL endpoint_id is kept (nothing to match). A carve removes a record when any set_spec
    element starts with one of that endpoint's prefixes; NULL/empty set_spec is kept.

    ENDPOINT_SETSPEC_KEEP inverts that for endpoints that are junk by default: a record survives
    only if its set_spec matches a keep prefix, so a NULL/empty set_spec is REMOVED there.

    oxjob #1000: a record from a COMPONENT_CARVE_NATIVE_ID_PREFIXES endpoint (figshare) whose
    extracted DOI ends in a component suffix (COMPONENT_DOI_SUFFIX) is removed -- a publisher's
    supplementary table/figure/SI file mirrored under the publisher's component DOI, which
    Crossref itself never mints. NULL ids or no doi entry is kept.

    oxjob #1311: a record from an ENDPOINT_PARATEXT_TITLE_DELETE endpoint (Cairn.info) whose
    folded title is a paratext heading (PARATEXT_TITLES / PARATEXT_TITLE_PATTERNS) is removed --
    a book's cover pages, bibliography, index, acknowledgements, preface. NULL title is kept here
    (apply_repo_policy_filters already drops it).

    oxjob #1647: HERITAGE_ENDPOINTS_TO_DELETE joins the denylist, and a record in a HERITAGE_ENDPOINT_SETSPEC_DELETE set
    of its endpoint is removed, EXACT setSpec match (heritage_feeds.py, generated). NULL/empty set_spec is kept.

    keep_when: same contract as apply_repo_policy_filters -- delete events carry the pre-image
    of the row being removed and must bypass every filter or the deletion never propagates.
    """
    # oxjob #1647: the cultural-heritage endpoints (heritage_feeds.py, generated) join the denylist.
    denylisted = F.col(endpoint_col).isin(*sorted(ENDPOINTS_TO_DELETE | HERITAGE_ENDPOINTS_TO_DELETE))

    # SQL-side lambda (the Repo.py filter idiom) -- a pyspark-side lambda with extra bound
    # params fails DLT analysis (2026-08-27, update e0fd1ae6).
    carved = F.lit(False)
    for endpoint_id, prefixes in ENDPOINT_SETSPEC_DELETE.items():
        likes = " OR ".join(f"s LIKE '{p}%'" for p in prefixes)
        in_carved_class = F.expr(
            f"exists(coalesce({set_spec_col}, array()), s -> {likes})")
        carved = carved | ((F.col(endpoint_col) == endpoint_id) & in_carved_class)

    # keep-list endpoints: everything EXCEPT the listed sets goes (oxjob #880 round 3b)
    for endpoint_id, prefixes in ENDPOINT_SETSPEC_KEEP.items():
        likes = " OR ".join(f"s LIKE '{p}%'" for p in prefixes)
        in_kept_class = F.expr(
            f"exists(coalesce({set_spec_col}, array()), s -> {likes})")
        carved = carved | ((F.col(endpoint_col) == endpoint_id) & ~in_kept_class)

    # oxjob #1647: cultural-heritage sets on endpoints we keep (heritage_feeds.py, generated from the checked unit
    # list). EXACT setSpec match, not the prefix LIKE above: the list holds thousands of DSpace / Digital Commons codes,
    # and a prefix would take siblings (col_10504_1 is a prefix of col_10504_10..19, and '_' is a LIKE wildcard).
    carved = carved | heritage_set_carve(endpoint_col, set_spec_col)

    # oxjob #954: ITM's podcast, policy and institutional-memory communities, exact setSpec match
    carved = carved | F.expr(itm_carve_sql(endpoint_col, set_spec_col))
    # oxjob #954: ITM's journal front matter (Créditos, Colofón), on the folded title
    itm_folded = _folded_title_col(title_col)
    carved = carved | (
        (F.col(endpoint_col) == ITM_ENDPOINT_ID)
        & F.coalesce((F.length(itm_folded) <= PARATEXT_PATTERN_MAX_LEN) & itm_folded.rlike(ITM_PARATEXT_TITLE_PATTERN),
                     F.lit(False)))

    # oxjob #1000: figshare-hosted publisher components, keyed on the OAI identifier prefix and the
    # DOI suffix. Same SQL-side lambda idiom as the setSpec carves.
    from_component_mirror = F.lit(False)
    for prefix in COMPONENT_CARVE_NATIVE_ID_PREFIXES:
        from_component_mirror = from_component_mirror | F.col(native_id_col).startswith(prefix)
    has_component_doi = F.expr(
        f"exists(coalesce({ids_col}, array()), "
        f"i -> i.namespace = 'doi' AND lower(i.id) RLIKE '{COMPONENT_DOI_SUFFIX}')")
    carved = carved | (from_component_mirror & has_component_doi)

    # oxjob #1311: Cairn paratext headings. Exact set on the folded title, then the regex families
    # gated by the length cap -- the same order as is_paratext_title().
    folded = _folded_title_col(title_col)
    in_pattern = F.lit(False)
    for pattern in PARATEXT_TITLE_PATTERNS:
        in_pattern = in_pattern | folded.rlike(pattern)
    is_paratext = folded.isin(*sorted(PARATEXT_TITLES)) | (
        (F.length(folded) <= PARATEXT_PATTERN_MAX_LEN) & in_pattern)
    carved = carved | (
        F.col(endpoint_col).isin(*sorted(ENDPOINT_PARATEXT_TITLE_DELETE))
        & F.coalesce(is_paratext, F.lit(False)))

    # oxjob #1000: NULL-safe. (NULL == endpoint_id) & ~in_kept_class is NULL, and ~(False | NULL)
    # is NULL, which filter() drops -- so the keep-list term (0.3.26) silently removed any record
    # with a NULL endpoint_id or native_id, contrary to the contract above. No production row has
    # ever had one (repo_works: 0 of 208.8M), but the contract should be true, not lucky.
    passes_policy = ~(F.coalesce(denylisted, F.lit(False)) | F.coalesce(carved, F.lit(False)))
    if keep_when is not None:
        passes_policy = keep_when | passes_policy
    return df.filter(passes_policy)
