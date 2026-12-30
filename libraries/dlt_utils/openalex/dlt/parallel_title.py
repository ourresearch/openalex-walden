"""Two titles in two languages joined as one: the work serves the first and lists the second in alternate_titles (oxjob #3767).

Crossref, repositories and MAG often deposit a work's title in two languages as one string: "Qualidade de vida de pacientes
... / Quality of life of patients ...", "디지털 컨버전스를 ... = A study of negotiation approach ...", "以脈衝雷射沉積 ...;Development
of Pulsed Laser Deposition ...", "Влияние ... (The influence of ...)". 342,965 works (305,754 visible) were served that way on
night 2026-12-20, almost always with nothing in alternate_titles. Following #1610's line (the first-listed title is the title,
the others go in alternate_titles), the first half is served and the second is added to alternate_titles.

The rule (plain SQL, `candidates_sql`): exactly one separator in the title (' = ', ' / ', ' // ', a semicolon, or a bracketed
title at the end), and halves that are
  - in different scripts (Latin, Cyrillic, Han/kana, Hangul, Arabic, other), each at least 4 letters, a Latin half 2+ words; or
  - both Latin, 3+ words each, of similar length (0.7-1.45), one with 2+ English function words and no Romance or German ones,
    the other with 2+ Romance or German function words of 2+ letters and no English ones.
Held whole (counted on scratch in oxjob #3767): a Latin title with another script's text in brackets (often a meeting or
series label), Hangul with Han (a gloss), a bracket holding a meeting or series word, a citation, a year, a review, a name
or species (bracketed Latin without English function words), halves that leave a bracket or a quote open, a half that reads
as a citation (name first, or a year last), book reviews, Latin halves joined by a semicolon, and any title with two or more
separators. Measured: two fresh seeded draws of 200 read against the record (194/200 right on the second, 0 words lost; the
holds added after it keep 187 of those 200, 186 right).

How it is served (display-only, the route of #1162 and #3359 under ruling D7): `title` keeps the whole string, so every merge
key, match key, topic and model input reads the title as deposited. CreateWorkAlternateTitles builds the candidates
(CANDIDATES_TABLE), passes the first half as the served title and the second half first among the candidates to the #1610
alternate-titles function, and keeps in TABLE only the works whose second half reached alternate_titles (so no word leaves
what the API shows). A CreateWorksEnriched cell (enriched_cell_sql, right after #3359's) stores TABLE's suffix (the separator
and the second half) in `title_author_statement`, which every publisher drops from the served title
(abstract_number.display_title_sql). A curated title is never split.
Revert: SWITCH_ON = False, write_alternate_titles_cells(), push: the next night serves whole titles and drops the added
alternate titles (the works re-stamp back).
"""

SWITCH_ON = True
BASE_TABLE = "openalex.works.openalex_works_base"
CURATED_FIELDS_TABLE = "openalex.works.work_curated_fields"
STATEMENT_DECISIONS_TABLE = "openalex.works.title_author_statement_decisions"   # #3359's stored answers (suffix NULL = whole)
IUCN_DOI = "https://doi.org/10.2305/iucn.%.rlts.%"   # #3359's IUCN Red List accounts (assessors in the title)
CANDIDATES_TABLE = "openalex.works.work_parallel_title_candidates"
TABLE = "openalex.works.work_parallel_titles"
ALTERNATES_TABLE = "openalex.works.work_alternate_titles"
ALT_NOTEBOOK = "notebooks/end2end/CreateWorkAlternateTitles.ipynb"
CANDIDATES_CELL = "-- oxjob #3767: a work whose title is two titles in two languages joined as one"
KEEP_CELL = "-- oxjob #3767: the splits whose second half reached alternate_titles"
CANDIDATES_MD = "### Two titles in two languages joined as one (oxjob #3767)"
ALTERNATES_CELL = "-- oxjob #1610: per work, from the Crossref record whose DOI"
_GENERATED = """-- GENERATED from libraries/dlt_utils/openalex/dlt/parallel_title.py: edit the module, then regenerate with its
-- write_alternate_titles_cells() (python3, from libraries/dlt_utils). A test fails when this cell and the module differ."""

# function words: English (strict), English (weak: also Romance or German words, counted only on a half with none of those),
# Romance and German (e, o, y count, but the Romance side needs 2+ of 2+ letters)
EN = ("the", "of", "and", "for", "with", "from", "to", "on", "by", "its", "their", "at", "between", "among", "using", "is",
      "are", "an", "into", "through", "during", "after", "towards", "toward", "versus", "how", "what", "why", "does", "which")
EN_WEAK = EN + ("in", "a", "under", "within", "without", "over")
ROM = ("de", "da", "do", "das", "dos", "em", "na", "nas", "nos", "para", "com", "por", "uma", "um", "la", "el", "los", "las", "y",
       "del", "al", "con", "una", "le", "les", "des", "du", "et", "dans", "pour", "sur", "une", "au", "aux", "der", "die", "und",
       "im", "mit", "für", "von", "zur", "zum", "den", "dem", "ein", "eine", "bei", "auf", "il", "della", "delle", "dei", "nel",
       "nella", "per", "di", "sobre", "entre", "sus", "se", "que", "en", "e", "o", "os")
ROM_ONE = ("e", "o", "y")
LABEL_WORDS = "記念|研究会|講演|支部|特集|大会|号"
# a bracketed English name of an institution or a serial, not a translated title ("日本語のタイトル (University of Tokyo)"): desk's
# outside review, 20 Dec 2026
_ORG = (r"(?i)^(the\\s+)?(university|department|institute|journal|proceedings|ministry|faculty|society|association|center|"
        r"centre|school|college|laboratory|hospital|academy|bulletin|annals|national|international)\\b")
# In SQL text a semicolon is written \\x3b in a regex and chr(59) elsewhere: the notebook runner splits a cell at every ';'.
_SEMI = r"(?<!&#?[a-zA-Z0-9]{1,8})\\x3b"
_ANY_EN = r"(?i)(?<!\\p{L})(" + "|".join(EN_WEAK) + r")(?!\\p{L})"
_ANY_ROM = r"(?i)(?<!\\p{L})(" + "|".join(w for w in ROM if w.isascii() and w not in ROM_ONE) + r")(?!\\p{L})"
_BRACKET = r"^(.*\\S)\\s*([\\[(（【])([^\\[\\]()（）【】]+)[\\])）】]\\s*[.。]?\\s*$"


def _arr(words):
    return "array(" + ", ".join("'" + w + "'" for w in words) + ")"


def _words(col, words):
    return f"size(array_intersect(split(lower({col}), '[^\\\\p{{L}}]+'), {_arr(words)}))"


def _letters(col, cls):
    return f"length(regexp_replace({col}, '[^{cls}]', ''))"


def _script(p):
    let = f"{p}_let"
    return (f"CASE WHEN {let} < 4 THEN 'short' WHEN {p}_lat >= 0.9 * {let} THEN 'latin' WHEN {p}_hang >= 0.5 * {let} THEN 'hangul' "
            f"WHEN {p}_cjk >= 0.5 * {let} THEN 'cjk' WHEN {p}_cyr >= 0.6 * {let} THEN 'cyrillic' WHEN {p}_ara >= 0.6 * {let} THEN 'arabic' "
            f"WHEN {p}_oth >= 0.6 * {let} THEN 'other-script' ELSE 'mixed' END")


def _counts(p, col):
    return ",\n    ".join([
        f"{_letters(col, chr(92) * 2 + 'p{L}')} AS {p}_let",
        f"{_letters(col, chr(92) * 2 + 'p{IsLatin}')} AS {p}_lat",
        f"{_letters(col, chr(92) * 2 + 'p{IsHan}' + chr(92) * 2 + 'p{IsHiragana}' + chr(92) * 2 + 'p{IsKatakana}')} AS {p}_cjk",
        f"{_letters(col, chr(92) * 2 + 'p{IsHangul}')} AS {p}_hang",
        f"{_letters(col, chr(92) * 2 + 'p{IsCyrillic}')} AS {p}_cyr",
        f"{_letters(col, chr(92) * 2 + 'p{IsArabic}')} AS {p}_ara",
        f"{_letters(col, ''.join(chr(92) * 2 + 'p{Is' + s + '}' for s in ('Greek', 'Hebrew', 'Thai', 'Devanagari', 'Georgian', 'Armenian')))} AS {p}_oth",
        f"size(split(trim({col}), '\\\\s+')) AS {p}_words",
        f"{_words(col, EN)} AS {p}_en",
        f"{_words(col, EN_WEAK)} AS {p}_enw",
        f"{_words(col, ROM)} AS {p}_rom",
        f"{_words(col, ROM_ONE)} AS {p}_rom1",
    ])


def _citation(col):
    return (f"({col} RLIKE '^\\\\p{{Lu}}[\\\\p{{L}}-]+,\\\\s' OR {col} RLIKE '^\\\\p{{Lu}}\\\\p{{L}}+ \\\\p{{Lu}}[\\\\p{{L}}-]+,\\\\s' "
            f"OR {col} RLIKE '\\\\b(1[5-9]|20)\\\\d\\\\d\\\\W*$')")


def _open(col, a, b):
    return f"regexp_count({col}, '{a}') <> regexp_count({col}, '{b}')"


def decisions_sql(source):
    """SELECT one row per candidate of `source` (a table or subquery with columns id, title, type): its decision ('split' or
    'hold: why'), the served first half, the suffix the served title drops (separator and second half) and the second half."""
    return f"""WITH s AS (
  SELECT id, title AS t, type,
    regexp_count(title, ' = ') AS n_eq, regexp_count(title, ' / ') AS n_sl, regexp_count(title, ' // ') AS n_dsl,
    regexp_count(title, '{_SEMI}') AS n_semi,
    regexp_extract(title, '{_BRACKET}', 1) AS br_left,
    regexp_extract(title, '{_BRACKET}', 2) AS br_open,
    regexp_extract(title, '{_BRACKET}', 3) AS br_in
  FROM {source}
  WHERE title IS NOT NULL
    AND (contains(title, ' = ') OR contains(title, ' / ') OR contains(title, ' // ') OR contains(title, chr(59))
         OR title RLIKE '[\\\\])）】]\\\\s*[.。]?\\\\s*$')
    -- cheap gate, a superset of what can split: a letter outside Latin script, or an English and a Romance or German word
    -- (on lower(title), as the word counts below: lower('İLE') is 'i' + a dot + 'le')
    AND (title RLIKE '[^\\\\P{{L}}\\\\p{{IsLatin}}]' OR (lower(title) RLIKE '{_ANY_EN}' AND lower(title) RLIKE '{_ANY_ROM}'))
), k AS (
  SELECT *, n_eq + n_sl + n_dsl + n_semi + CASE WHEN br_in <> '' THEN 1 ELSE 0 END AS n_sep,
    CASE WHEN n_dsl = 1 THEN 'dslash' WHEN n_eq = 1 THEN 'eq' WHEN n_sl = 1 THEN 'slash' WHEN n_semi = 1 THEN 'semi'
         WHEN br_in <> '' THEN CASE WHEN br_open IN ('[', '【') THEN 'square' ELSE 'paren' END END AS kind
  FROM s
), h AS (
  SELECT *,
    CASE kind WHEN 'dslash' THEN substring_index(t, ' // ', 1) WHEN 'eq' THEN substring_index(t, ' = ', 1)
              WHEN 'slash' THEN substring_index(t, ' / ', 1) WHEN 'semi' THEN regexp_extract(t, '^(.*?){_SEMI}', 1)
              ELSE br_left END AS l0,
    CASE kind WHEN 'dslash' THEN substring_index(t, ' // ', -1) WHEN 'eq' THEN substring_index(t, ' = ', -1)
              WHEN 'slash' THEN substring_index(t, ' / ', -1) WHEN 'semi' THEN regexp_extract(t, '{_SEMI}(.*)$', 1)
              ELSE br_in END AS r0
  FROM k WHERE n_sep >= 1
), c AS (
  SELECT *, regexp_replace(l0, '[\\\\s:\\\\x3b,=/]+$', '') AS lh,
    regexp_replace(trim(r0), '^[\\\\s:\\\\x3b,=/\\\\[(（【]+|[\\\\s.。:\\\\x3b,=/\\\\])）】]+$', '') AS rh
  FROM h
), m AS (
  SELECT *,
    {_counts('l', 'lh')},
    {_counts('r', 'rh')}
  FROM c
), b AS (
  SELECT *, {_script('l')} AS l_script, {_script('r')} AS r_script FROM m
), q AS (
  SELECT *,
    CASE WHEN l_script NOT IN ('short', 'mixed') AND r_script NOT IN ('short', 'mixed') AND l_script <> r_script
              AND (l_script <> 'latin' OR (l_words >= 2 AND l_let >= 8)) AND (r_script <> 'latin' OR (r_words >= 2 AND r_let >= 8)) THEN 'scripts'
         WHEN l_script = 'latin' AND r_script = 'latin' AND l_words >= 3 AND r_words >= 3
              AND ((l_rom >= 2 AND l_en = 0 AND r_enw >= 2 AND r_rom = 0) OR (l_enw >= 2 AND l_rom = 0 AND r_rom >= 2 AND r_en = 0)) THEN 'words' END AS basis
  FROM b
), d AS (
  SELECT *,
    CASE WHEN n_sep >= 2 THEN 'hold: two or more separators'
         WHEN basis = 'words' AND (CASE WHEN l_rom > 0 THEN l_rom - l_rom1 ELSE r_rom - r_rom1 END) < 2 THEN 'hold: Romance side has under 2 Romance words of 2+ letters'
         WHEN basis = 'words' AND (r_let < 0.7 * l_let OR r_let > 1.45 * l_let) THEN 'hold: Latin halves too different in length for a translation'
         WHEN rh RLIKE '(?i)^\\\\W*(評|评|書評|书评|서평|review|rezension|recensi|rese[nñ]a|compte[s]? rendu)' THEN 'hold: second half is a review citation'
         WHEN regexp_count(lh, '"') % 2 = 1 OR regexp_count(rh, '"') % 2 = 1 OR {_open('lh', '«', '»')} OR {_open('rh', '«', '»')}
           OR {_open('lh', '“', '”')} OR {_open('rh', '“', '”')} THEN 'hold: a half leaves a quote open'
         WHEN kind IN ('paren', 'square') AND lh RLIKE '[；\\\\x3b]\\\\s*$' THEN 'hold: first half ends in a semicolon (a list, not a title)'
         WHEN kind = 'semi' AND basis = 'words' THEN 'hold: Latin halves joined by a semicolon (often two works listed)'
         WHEN kind IN ('paren', 'square') AND l_script = 'latin' AND r_script <> 'latin' THEN 'hold: Latin title (other-script label in brackets)'
         WHEN type = 'book-review' THEN 'hold: book review (the halves are often two reviewed books)'
         WHEN (l_script = 'latin' AND {_citation('lh')}) OR (r_script = 'latin' AND {_citation('rh')}) THEN 'hold: a half reads as a citation (name first, or a year last)'
         WHEN l_script IN ('hangul', 'cjk') AND r_script IN ('hangul', 'cjk') THEN 'hold: Hangul and Han (a gloss)'
         WHEN kind IN ('paren', 'square') AND rh RLIKE '{LABEL_WORDS}' THEN 'hold: meeting or series label word in brackets'
         WHEN kind IN ('paren', 'square') AND basis = 'scripts' AND l_script <> 'latin' AND (r_en = 0 OR r_words < 3) THEN 'hold: bracketed Latin is not a translated title (name, species, transliteration)'
         WHEN kind IN ('paren', 'square') AND rh RLIKE '(?i)\\\\b(vol|no|nr|pp|ed)\\\\.?\\\\s*\\\\d|\\\\b(1[5-9]|20)\\\\d\\\\d\\\\b' THEN 'hold: bracket holds a citation or year'
         WHEN {_open('lh', '[(]', '[)]')} OR {_open('lh', '\\\\[', '\\\\]')} OR {_open('rh', '[(]', '[)]')} OR {_open('rh', '\\\\[', '\\\\]')} THEN 'hold: a half leaves a bracket open'
         WHEN {_open('lh', '（', '）')} OR {_open('rh', '（', '）')} OR {_open('lh', '【', '】')} OR {_open('rh', '【', '】')} THEN 'hold: a half leaves a full-width bracket open'
         WHEN lh RLIKE '&#?[a-zA-Z0-9]{{1,8}}$' OR rh RLIKE '&#?[a-zA-Z0-9]{{1,8}}$' THEN 'hold: a half ends in a cut HTML entity'
         WHEN kind IN ('paren', 'square') AND rh RLIKE '{_ORG}' THEN 'hold: bracket holds an institution or journal name'
         WHEN NOT startswith(t, lh) OR trim(lh) = '' OR trim(rh) = '' THEN 'hold: halves do not rebuild the title'
         ELSE 'split' END AS decision
  FROM q WHERE basis IS NOT NULL
)
SELECT id, decision, kind, basis, l_script || '>' || r_script AS scripts, lh AS served, substr(t, length(lh) + 1) AS suffix, rh AS parallel
FROM d"""


def candidates_cell_sql(switch_on=None, base_table=BASE_TABLE, curated_table=CURATED_FIELDS_TABLE, table=CANDIDATES_TABLE,
                        statements_table=STATEMENT_DECISIONS_TABLE):
    """The CreateWorkAlternateTitles cell that builds tonight's candidates (before the per-work alternate titles cell)."""
    on = SWITCH_ON if switch_on is None else switch_on
    comment = ("oxjob #3767: works whose title is two titles in two languages joined as one: the served first half, the suffix the "
               "served title drops (separator and second half), the second half (for alternate_titles). Rebuilt by "
               "CreateWorkAlternateTitles each run.")
    empty = f"""CREATE OR REPLACE TABLE {table} (
    work_id BIGINT, served STRING, suffix STRING, parallel STRING, kind STRING, basis STRING, scripts STRING
  ) COMMENT '{comment}'"""
    header = f"""{CANDIDATES_CELL} ("Qualidade de vida ... / Quality of life
-- ..."): the first half is the title, the second goes in alternate_titles (#1610's line: the first-listed title is the title).
{_GENERATED}
-- Switch SWITCH_ON = {on}. `title` keeps the whole string (display-only, ruling D7 route of #1162 and #3359): no merge or match
-- key changes. One row per work the rule splits (decision 'split' in the module's decisions_sql), curated titles left out.
-- The next cell passes the first half as the served title and the second half first to the alternate-titles function; the
-- cell after it keeps in {TABLE} only the works whose second half reached alternate_titles."""
    if not on:
        return header + f"""
-- Switched off: no candidates, so every title is served whole and no second half is added.
{empty}"""
    source = f"""(SELECT w.id, w.title, w.type FROM {base_table} w
    LEFT ANTI JOIN (SELECT DISTINCT work_id FROM {curated_table} WHERE title IS NOT NULL) cur ON cur.work_id = w.id
    -- a title #3359 cuts as a catalogue author statement (its stored answer), or an IUCN account, is #3359's: its tail is
    -- not a second title, so it never goes in alternate_titles (desk's outside review, 20 Dec 2026)
    LEFT ANTI JOIN (SELECT work_id FROM {statements_table} WHERE suffix IS NOT NULL) st ON st.work_id = w.id
    WHERE NOT coalesce(w.doi LIKE '{IUCN_DOI}', false))"""
    return header + f"""
-- Any error: an empty table, so every title is served whole tonight and the night goes on.
BEGIN
  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    {empty};
    SELECT 'parallel titles failed, every title served whole tonight' AS parallel_titles;
  END;
  CREATE OR REPLACE TABLE {table}
  COMMENT '{comment}'
  AS
  SELECT id AS work_id, served, suffix, parallel, kind, basis, scripts
  FROM (
{decisions_sql(source)}
  )
  WHERE decision = 'split'
  QUALIFY row_number() OVER (PARTITION BY id ORDER BY suffix) = 1;
END"""


def keep_cell_sql(candidates=CANDIDATES_TABLE, alternates=ALTERNATES_TABLE, table=TABLE):
    """The cell after the per-work alternate titles cell: the splits whose second half is in the work's alternate_titles
    (the function cleans and may drop a value), compared on letters and digits. Only these are served split."""
    key = "lower(regexp_replace({}, '[^\\\\p{{L}}\\\\p{{N}}]', ''))"
    comment = ("oxjob #3767: works served the first of their two joined titles (served) with the second (parallel) in "
               "alternate_titles. suffix = what the served title drops. Rebuilt by CreateWorkAlternateTitles each run.")
    return f"""{KEEP_CELL}, so the served title drops only what
-- alternate_titles shows (no word leaves what the API serves). CreateWorksEnriched's #3767 cell (after #3359's) stores their
-- suffix in title_author_statement, which every publisher drops from the served title.
{_GENERATED}
-- Any error: an empty table, so every title is served whole tonight and the night goes on.
BEGIN
  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    CREATE OR REPLACE TABLE {table} (
      work_id BIGINT, served STRING, suffix STRING, parallel STRING, kind STRING, basis STRING, scripts STRING
    ) COMMENT '{comment}';
    SELECT 'parallel titles keep failed, every title served whole tonight' AS parallel_titles;
  END;
  CREATE OR REPLACE TABLE {table}
  COMMENT '{comment}'
  AS
  SELECT p.work_id, p.served, p.suffix, p.parallel, p.kind, p.basis, p.scripts
  FROM {candidates} p
  JOIN {alternates} a ON a.work_id = p.work_id
  WHERE exists(a.alternate_titles, x -> {key.format('x')} = {key.format('p.parallel')});
END"""


ALTERNATES_SELECT_OLD = """         openalex.common.crossref_alternate_titles(
           array(w.title), concat(coalesce(a.alternate_titles, array()), array(p.vernacular_title),
                                coalesce(d.alternate_titles, array()), coalesce(r.alternate_titles, array()))
         ) AS alternate_titles"""
ALTERNATES_SELECT_NEW = """         openalex.common.crossref_alternate_titles(
           array(coalesce(pt.served, w.title)),
           concat(array(pt.parallel), coalesce(a.alternate_titles, array()), array(p.vernacular_title),
                  coalesce(d.alternate_titles, array()), coalesce(r.alternate_titles, array()))
         ) AS alternate_titles"""
ALTERNATES_JOIN_OLD = """  LEFT JOIN openalex.works.datacite_alternate_titles d
    ON w.doi LIKE 'https://doi.org/%' AND d.doi = substring(w.doi, 17)
  LEFT JOIN openalex.works.repo_alternate_titles r
    ON r.work_id = w.id AND r.native_id = w.primary_location.native_id AND r.served_title = w.title
  WHERE trim(w.title) <> '' AND (a.native_id IS NOT NULL OR p.pmid IS NOT NULL OR d.doi IS NOT NULL OR r.work_id IS NOT NULL)"""
ALTERNATES_JOIN_NEW = f"""  LEFT JOIN openalex.works.datacite_alternate_titles d
    ON w.doi LIKE 'https://doi.org/%' AND d.doi = substring(w.doi, 17)
  LEFT JOIN openalex.works.repo_alternate_titles r
    ON r.work_id = w.id AND r.native_id = w.primary_location.native_id AND r.served_title = w.title
  LEFT JOIN {CANDIDATES_TABLE} pt ON pt.work_id = w.id
  WHERE trim(w.title) <> '' AND (a.native_id IS NOT NULL OR p.pmid IS NOT NULL OR d.doi IS NOT NULL OR r.work_id IS NOT NULL
                              OR pt.work_id IS NOT NULL)"""
ALTERNATES_NOTE = """-- oxjob #3767: a title that is two titles in two languages joined as one (work_parallel_title_candidates, the cell above) is
-- compared as its first half, and its second half comes first among the candidates (so the cap of 5 never drops it)."""


def _alt_nb_path():
    from pathlib import Path
    return Path(__file__).resolve().parents[4] / ALT_NOTEBOOK


def _src(cell):
    return "".join(cell["source"]) if isinstance(cell["source"], list) else cell["source"]


def _set(cell, text):
    cell["source"] = text if isinstance(cell["source"], str) else text.splitlines(keepends=True)


def _new_cell(kind, text):
    cell = {"cell_type": kind, "metadata": {}, "source": text.splitlines(keepends=True)}
    if kind == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    return cell


def alternates_cell_sql(old):
    """The per-work alternate titles cell with the #3767 join (idempotent)."""
    if ALTERNATES_NOTE in old:
        return old
    if ALTERNATES_SELECT_OLD not in old or ALTERNATES_JOIN_OLD not in old:
        raise ValueError("the per-work alternate titles cell changed: update parallel_title.ALTERNATES_*_OLD")
    marker = "CREATE OR REPLACE TABLE openalex.works.work_alternate_titles"
    return (old.replace(ALTERNATES_SELECT_OLD, ALTERNATES_SELECT_NEW).replace(ALTERNATES_JOIN_OLD, ALTERNATES_JOIN_NEW)
            .replace(marker, ALTERNATES_NOTE + "\n" + marker, 1))


MARKDOWN = f"""{CANDIDATES_MD}

Crossref, repositories and MAG often deposit a work's title in two languages as one string ("Qualidade de vida de pacientes ...
/ Quality of life of patients ...", "디지털 컨버전스를 ... = A study of negotiation approach ..."): 342,965 works on night
2026-12-20, almost all with nothing in `alternate_titles`. Following #1610's line (the first-listed title is the title), the
work serves the first half and lists the second in `alternate_titles`. The rule, its holds and its bar are in
`libraries/dlt_utils/openalex/dlt/parallel_title.py` (generated cells); `title` keeps the whole string, so no merge or match
key changes (ruling D7, display-only like #1162 and #3359). Revert: `SWITCH_ON = False` there, regenerate, push."""


def write_alternate_titles_cells(path=None):
    """Put the #3767 cells into CreateWorkAlternateTitles.ipynb (markdown and candidates cell before the per-work cell, the
    keep cell after it) and the join into the per-work cell; rewrite them when present. Every other cell stays byte for byte."""
    import json
    path = path or _alt_nb_path()
    nb = json.loads(path.read_text(encoding="utf-8"))
    cells = [c for c in nb["cells"] if not (_src(c).startswith(CANDIDATES_CELL) or _src(c).startswith(KEEP_CELL)
                                            or _src(c).startswith(CANDIDATES_MD))]
    i = next(i for i, c in enumerate(cells) if _src(c).startswith(ALTERNATES_CELL))
    _set(cells[i], alternates_cell_sql(_src(cells[i])))
    cells[i + 1:i + 1] = [_new_cell("code", keep_cell_sql())]
    cells[i:i] = [_new_cell("markdown", MARKDOWN), _new_cell("code", candidates_cell_sql())]
    nb["cells"] = cells
    path.write_text(json.dumps(nb, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


def alternate_titles_cells_in_notebook(path=None):
    import json
    nb = json.loads((path or _alt_nb_path()).read_text(encoding="utf-8"))
    srcs = [_src(c) for c in nb["cells"]]
    return {k: next((s for s in srcs if s.startswith(k)), None) for k in (CANDIDATES_CELL, KEEP_CELL)}

# ---- CreateWorksEnriched: one plain MERGE from the prebuilt per-work table (oxjob #2198: no logic in Works_Enriched) ----
ENRICHED_NOTEBOOK = "notebooks/end2end/CreateWorksEnriched.ipynb"
BUILD_TABLE = "openalex.works.openalex_works_build"
ENRICHED_CELL = "-- oxjob #3767: the second of two titles joined in two languages leaves the served title"
AFTER_CELL = "-- oxjob #3359: the library catalogue's author statement a work's served title drops."


def enriched_cell_sql(build_table=BUILD_TABLE, table=TABLE):
    """The CreateWorksEnriched cell right after #3359's: the suffix of each work in TABLE goes in title_author_statement (the
    column every publisher drops from the served title) when #3359 set none tonight and the title drops no abstract number."""
    return f"""{ENRICHED_CELL}
-- ("Qualidade de vida ... / Quality of life ..." is served "Qualidade de vida ...", the second half is in alternate_titles).
{_GENERATED.replace("write_alternate_titles_cells()", "write_enriched_cell()")}
-- {table} is built tonight by CreateWorkAlternateTitles (the rule, its holds and its bar: parallel_title.py). Its suffix goes in
-- title_author_statement (#3359's column: abstract_number.display_title_sql drops it in every publisher); `title` keeps the
-- whole string, so no merge or match key changes (ruling D7, display-only). A work whose title already drops a catalogue
-- statement, an IUCN assessor list or an abstract number keeps that. Any error: titles stay whole tonight, the night goes on.
BEGIN
  DECLARE EXIT HANDLER FOR SQLEXCEPTION
    SELECT 'parallel titles not applied tonight, titles served whole' AS parallel_titles;
  MERGE INTO {build_table} AS t
  USING {table} AS p
  ON t.id = p.work_id
  WHEN MATCHED AND t.title_author_statement IS NULL AND t.title_abstract_number IS NULL AND t.title = p.served || p.suffix
    THEN UPDATE SET t.title_author_statement = p.suffix;
END"""


def _enriched_nb_path():
    from pathlib import Path
    return Path(__file__).resolve().parents[4] / ENRICHED_NOTEBOOK


def write_enriched_cell(path=None):
    """Put (or rewrite) the #3767 cell right after #3359's strip cell in CreateWorksEnriched.ipynb; every other cell stays."""
    import json
    path = path or _enriched_nb_path()
    nb = json.loads(path.read_text(encoding="utf-8"))
    cells = [c for c in nb["cells"] if not _src(c).startswith(ENRICHED_CELL)]
    i = next(i for i, c in enumerate(cells) if _src(c).startswith(AFTER_CELL))
    cells[i + 1:i + 1] = [_new_cell("code", enriched_cell_sql())]
    nb["cells"] = cells
    path.write_text(json.dumps(nb, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


def enriched_cell_in_notebook(path=None):
    import json
    nb = json.loads((path or _enriched_nb_path()).read_text(encoding="utf-8"))
    return next((_src(c) for c in nb["cells"] if _src(c).startswith(ENRICHED_CELL)), None)
