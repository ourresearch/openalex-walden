"""Start year read from the grant number (IAMHRF item 5, oxjob #TBD-JOB), for funders whose numbers carry a year.

CNPq's process numbers read NNNNNN/YYYY-D (216981/2014-0): the year is when the application was filed, which can be a year
before the money starts. Kyle (3 Dec): "for this funder, this means that's the start year". `years/number_years.csv` holds one
row per funder: the pattern, which group is the year, a pattern that counts the numbers in the text, the funder's first year,
and an example the table must read (checked every run).

Only awards with no start year and no start date get one; a year from any source is never changed. For each such award of a
listed funder, the number (`funder_award_id`) is normalised (dashes and their escaped forms to '-', odd spaces to ' ',
padded with a space each side) and read:
  NO_NUMBER      the pattern does not match;
  MANY_NUMBERS   more than one distinct number in the text (count_pattern, on the text without '.', ',' or spaces);
  BEFORE_FUNDER  the year is before the funder's first year;  AFTER_RUN_YEAR  after this year;
  NO_PAPER       no linked paper with a publication year (nothing to check the year against);
  AFTER_PAPER    the year is after the earliest linked paper's publication year;
  READ           served as start_year.
A two-digit year takes the one century that puts it at or after the funder's first year (CNPq: 51-99 -> 19yy, else 20yy).
Patterns use no backslash and no lookaround, so Spark (Java regex) and the DuckDB tests (RE2) read them the same way.

Config: "number_years": {"mark": false}. Without the key the step does nothing (rollback: remove it). With "mark": true each
award whose year was read from its number also serves start_year_basis = 'grant_number' (null on every other award); the
search index must map it first (notebooks/elastic/PatchAwardStartYearBasisMapping.py) and the API must know it.
"""
import csv
import re
from pathlib import Path

from stable_award_ids import literal

TABLE = "years/number_years.csv"
COLUMNS = ("funder_id", "funder", "pattern", "year_group", "count_pattern", "earliest_year", "example", "example_year", "meaning")
BASIS = "grant_number"
OUTCOMES = ("READ", "NO_NUMBER", "MANY_NUMBERS", "BEFORE_FUNDER", "AFTER_RUN_YEAR", "NO_PAPER", "AFTER_PAPER")
# dashes as characters, and as the escaped text some deposits carry (168643/2017–0, 88887.136273/2017&#8211;00)
DASH_CHARS = "‐‑‒–—―−﹘﹣－"
DASH_TEXT = tuple("\\u%04x" % c for c in range(0x2010, 0x2016)) + ("\\u2212",) + tuple("&#%d;" % c for c in range(8208, 8214)) \
    + ("&#8722;", "&ndash;", "&mdash;", "&minus;")
SPACE_CHARS = " " + "".join(chr(c) for c in range(0x2000, 0x200c)) + "  　"


def enabled(c):
    return "number_years" in c.config


def marked(c):
    return enabled(c) and bool(c.config["number_years"].get("mark"))


def read_table(package_root):
    """The pattern table, validated: a bad row stops the run before anything is read with it."""
    with open(Path(package_root) / TABLE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise ValueError(f"NUMBER_YEARS_TABLE: columns {reader.fieldnames} != {COLUMNS}")
        rows = list(reader)
    seen = set()
    for row in rows:
        fid = row["funder_id"]
        if not fid.isdigit() or fid in seen:
            raise ValueError(f"NUMBER_YEARS_TABLE: funder_id {fid!r} not a number or listed twice")
        seen.add(fid)
        for col in ("pattern", "count_pattern"):
            p = row[col]
            if "\\" in p or "'" in p or re.search(r"\(\?[=!<]", p):
                raise ValueError(f"NUMBER_YEARS_TABLE: {fid} {col} uses a backslash, quote or lookaround (Spark and RE2 differ)")
            re.compile(p)
        if not row["year_group"].isdigit() or not 1 <= int(row["year_group"]) <= re.compile(row["pattern"]).groups:
            raise ValueError(f"NUMBER_YEARS_TABLE: {fid} year_group {row['year_group']!r} is not a group of its pattern")
        if not row["earliest_year"].isdigit() or not 1800 <= int(row["earliest_year"]) <= 2100:
            raise ValueError(f"NUMBER_YEARS_TABLE: {fid} earliest_year {row['earliest_year']!r}")
        got = read_number(row["example"], row)
        if not row["example_year"].isdigit() or got != (int(row["example_year"]), 1):
            raise ValueError(f"NUMBER_YEARS_TABLE: {fid} reads its example {row['example']!r} as {got}, not {row['example_year']}")
    return rows


# ---------- the reference in Python (the tests and the dev check compare the SQL with it) ----------
def normalise(text):
    s = text or ""
    for d in DASH_TEXT:
        s = s.replace(d, "-")
    s = s.translate({ord(ch): "-" for ch in DASH_CHARS}).translate({ord(ch): " " for ch in SPACE_CHARS})
    return " " + s + " "


def year_of(text, earliest):
    if len(text) == 4:
        return int(text)
    if len(text) == 2:
        return 1900 + int(text) if 1900 + int(text) >= earliest else 2000 + int(text)
    return None


def read_number(raw, row):
    """(year or None, number of distinct numbers) for one funder_award_id."""
    s = normalise(raw)
    m = re.search(row["pattern"], s)
    hits = set(re.findall(row["count_pattern"], re.sub("[., ]", "", s)))
    return (year_of(m.group(int(row["year_group"])), int(row["earliest_year"])) if m else None), len(hits)


def outcome(year, numbers, earliest, run_year, first_paper_year):
    if year is None:
        return "NO_NUMBER"
    if numbers > 1:
        return "MANY_NUMBERS"
    if year < earliest:
        return "BEFORE_FUNDER"
    if year > run_year:
        return "AFTER_RUN_YEAR"
    if first_paper_year is None:
        return "NO_PAPER"
    if year > first_paper_year:
        return "AFTER_PAPER"
    return "READ"


# ---------- the same in Spark SQL ----------
def text_sql(d):
    """A dash text as SQL: chr(92) for the backslash, so Spark and DuckDB read the literal alike."""
    return f"concat(chr(92),{literal(d[1:])})" if d.startswith("\\") else literal(d)


def normalised_sql(col):
    x = f"coalesce({col},'')"
    for d in DASH_TEXT:
        x = f"replace({x},{text_sql(d)},'-')"
    return f"concat(' ',translate({x},{literal(DASH_CHARS + SPACE_CHARS)},{literal('-' * len(DASH_CHARS) + ' ' * len(SPACE_CHARS))}),' ')"


def year_sql(text, earliest):
    n = f"CAST({text} AS INT)"
    return (f"CASE WHEN length({text})=4 THEN {n} WHEN length({text})=2 THEN "
            f"CASE WHEN 1900+{n}>={earliest} THEN 1900+{n} ELSE 2000+{n} END END")


def parse_sql(awards, rows):
    """One row per award of a listed funder with no start year or date: its year as read (or null) and the count of numbers."""
    parts = []
    for row in rows:
        earliest = int(row["earliest_year"])
        text = f"regexp_extract(a.s,{literal(row['pattern'])},{int(row['year_group'])})"
        parts.append(f"""SELECT a.id,a.funder_id,a.funder_award_id,{earliest} earliest_year,{year_sql(text, earliest)} year,
          size(array_distinct(regexp_extract_all(regexp_replace(a.s,'[., ]',''),{literal(row['count_pattern'])},0))) numbers
          FROM (SELECT id,funder_id,funder_award_id,{normalised_sql('funder_award_id')} s FROM {awards}
            WHERE funder_id={int(row['funder_id'])} AND start_year IS NULL AND start_date IS NULL AND funder_award_id IS NOT NULL) a""")
    return " UNION ALL ".join(parts)


def outcome_sql(run_year):
    return f"""CASE WHEN year IS NULL THEN 'NO_NUMBER' WHEN numbers>1 THEN 'MANY_NUMBERS' WHEN year<earliest_year THEN 'BEFORE_FUNDER'
      WHEN year>{run_year} THEN 'AFTER_RUN_YEAR' WHEN first_paper_year IS NULL THEN 'NO_PAPER'
      WHEN year>first_paper_year THEN 'AFTER_PAPER' ELSE 'READ' END"""


def project(c):
    """After the NIH projection: fill start_year from the number where nothing else gave one (awards_candidate, same rows)."""
    if not enabled(c):
        return
    r = c.r
    rows = read_table(c.config["package_root"])
    run_year = "year(CAST(:ts AS TIMESTAMP))"
    c.artifact("number_years_parsed", parse_sql(f"{r}awards_candidate", rows))
    # the papers each award is served on tonight (works' embedded links, as funded_outputs); the earliest dated one
    c.artifact("number_years_papers", f"""SELECT l.stable_id id,
        min(CASE WHEN w.publication_year BETWEEN 1900 AND {run_year}+1 THEN w.publication_year END) first_paper_year,
        count(DISTINCT l.work_id) papers
      FROM {r}embedded_links_resolved l JOIN (SELECT id FROM {r}number_years_parsed WHERE year IS NOT NULL) p ON p.id=l.stable_id
      JOIN works_v w ON w.id=l.work_id WHERE l.status='ACTIVE' GROUP BY l.stable_id""")
    c.artifact("number_years", f"""SELECT x.*,{outcome_sql(run_year)} outcome FROM (
      SELECT p.*,q.first_paper_year,q.papers FROM {r}number_years_parsed p LEFT JOIN {r}number_years_papers q USING(id)) x""")
    c.zero("NUMBER_YEARS_UNIQUE", f"SELECT id FROM {r}number_years GROUP BY id HAVING count(*)<>1")
    for o in OUTCOMES:
        c.count("number_years_" + o.lower(), f"(SELECT id FROM {r}number_years WHERE outcome={literal(o)}) x")
    c.artifact("awards_candidate_before_number_years", f"SELECT * FROM {r}awards_candidate")
    basis = f",CASE WHEN n.id IS NOT NULL THEN {literal(BASIS)} END start_year_basis" if marked(c) else ""
    c.artifact("awards_candidate", f"""SELECT a.* EXCEPT(start_year),coalesce(a.start_year,n.year) start_year{basis}
      FROM {r}awards_candidate_before_number_years a LEFT JOIN (SELECT id,year FROM {r}number_years WHERE outcome='READ') n ON n.id=a.id""")
    c.zero("NUMBER_YEARS_SAME_ROWS", f"""(SELECT id FROM {r}awards_candidate EXCEPT ALL SELECT id FROM {r}awards_candidate_before_number_years)
      UNION ALL (SELECT id FROM {r}awards_candidate_before_number_years EXCEPT ALL SELECT id FROM {r}awards_candidate)""")
    # a year from any source stays; only a READ row with no year or date gains one, and exactly its read year
    c.zero("NUMBER_YEARS_ONLY_BLANK_YEARS", f"""SELECT a.id,b.start_year before_year,a.start_year after_year
      FROM {r}awards_candidate a JOIN {r}awards_candidate_before_number_years b USING(id)
      LEFT JOIN (SELECT id,year FROM {r}number_years WHERE outcome='READ') n ON n.id=a.id
      WHERE NOT (a.start_year <=> coalesce(b.start_year,n.year))
        OR (n.id IS NOT NULL AND (b.start_year IS NOT NULL OR b.start_date IS NOT NULL))""")
