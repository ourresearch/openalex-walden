"""Award dates that can't be right are not served (oxjob #4162, ticket 31353, 28 Dec 2026).

Funder feeds sometimes state a date no grant can have: NIHR's NIHR200695(08) ends 0224-08-16, EPSRC's 2744608 (Gateway to Research)
ends 2202-03-30, a USAID modification runs 2209-06-01 to 2209-07-01, ADA's 1-24-INI-01 runs 2024-01-01 to 1930-12-31, NSF's 7301509
1973-08-01 to 1902-12-31, DEFRA's FC1204 2025-04 to 2015-03, NSF's 000C310 1964-01-01 to 2073-01-01. Each is the funder's own value, read
as the feed gives it (the raw tables hold it unchanged). This step runs on the served grant after every fill, just before curations, so
a curated date still wins. It never writes a corrected date; it leaves a field empty:

  range     a date whose year is below 1000 or above 2100 is not served, and its year goes with it; so does a year outside that range
            with no date. (awards_candidate already empties start_year/end_year when the start is in a later year than next year; this
            empties the dates beside them too.)
  order     an end more than a year (366 days) before the start: one of the two is wrong and the record can't say which, so neither
            date nor year is served. A year-only record: an end year more than one year before the start year. One exception: an end
            that is the 1900-01-01 or 1970-01-01 placeholder (NSF, NAFOSTED) is the wrong one, so only the end goes.
            An end up to a year before the start is left alone: that is a fiscal-year reading (KAKEN's one-year grants), fixed where it
            is read, not here.
  span      an end more than 60 years after the start is not a grant's end (CONAHCYT's SNII emeritus appointments run 100 years, HRSA
            and USDA write 2099 or 2100 for no end, NSF's 000C310 2073): the end is not served. The longest real runs are NIH projects
            renewed since the 1970s, under 60 years.

Prizes and medals are single-year records (start = end), so none of the three touches them. Sized on awards_api, 28 Dec 2026: 1,688
of 15,667,583 grants (range 649, order 489, span 550). Counts: date_guard_<rule>; rows: award_date_guard (scratch, one row per grant).
Off unless config date_guard is true. The same SQL runs on Spark and in DuckDB (tests/test_award_dates.py).
"""

MIN_YEAR, MAX_YEAR = 1000, 2100
MAX_INVERSION_DAYS = 366
MAX_SPAN_YEARS = 60
PLACEHOLDER_ENDS = ("1900-01-01", "1970-01-01")
RULES = ("range", "order", "span")


def enabled(c):
    return c.config.get("date_guard") is True


def _out(e):
    return f"({e} IS NOT NULL AND NOT {e} BETWEEN {MIN_YEAR} AND {MAX_YEAR})"


def decisions_sql(relation):
    """One row per grant in relation: the dates and years it keeps (s, e, sy, ey) and the rule that withheld one (NULL: none)."""
    placeholders = ",".join(f"DATE'{d}'" for d in PLACEHOLDER_ENDS)
    return f"""WITH r AS (SELECT id,start_date,end_date,start_year,end_year,
        CASE WHEN {_out('year(start_date)')} THEN NULL ELSE start_date END s1,
        CASE WHEN {_out('year(end_date)')} THEN NULL ELSE end_date END e1,
        CASE WHEN {_out('start_year')} OR ({_out('year(start_date)')} AND start_year=year(start_date)) THEN NULL ELSE start_year END sy1,
        CASE WHEN {_out('end_year')} OR ({_out('year(end_date)')} AND end_year=year(end_date)) THEN NULL ELSE end_year END ey1
      FROM {relation}),
    o AS (SELECT r.*,
        coalesce((s1 IS NOT NULL AND e1 IS NOT NULL AND datediff(s1,e1)>{MAX_INVERSION_DAYS})
          OR (s1 IS NULL AND e1 IS NULL AND sy1 IS NOT NULL AND ey1 IS NOT NULL AND ey1<sy1-1),false) inverted,
        coalesce(e1 IN ({placeholders}),false) placeholder_end
      FROM r),
    t AS (SELECT o.*,
        CASE WHEN inverted AND NOT placeholder_end THEN NULL ELSE s1 END s2,
        CASE WHEN inverted AND NOT placeholder_end THEN NULL ELSE sy1 END sy2,
        CASE WHEN inverted THEN NULL ELSE e1 END e2,
        CASE WHEN inverted THEN NULL ELSE ey1 END ey2
      FROM o),
    s AS (SELECT t.*,coalesce(coalesce(year(e2),ey2)-coalesce(year(s2),sy2)>{MAX_SPAN_YEARS},false) long_span FROM t)
    SELECT id,start_date,end_date,start_year,end_year,s2 s,CASE WHEN long_span THEN NULL ELSE e2 END e,sy2 sy,
      CASE WHEN long_span THEN NULL ELSE ey2 END ey,
      CASE WHEN NOT (start_date<=>s1 AND end_date<=>e1 AND start_year<=>sy1 AND end_year<=>ey1) THEN 'range'
           WHEN inverted THEN 'order' WHEN long_span THEN 'span' END rule
    FROM s"""


def guard(c):
    """awards_candidate with the dates that can't be right emptied (same rows and columns; the four date columns move last, as
    number_years moves start_year); nothing when off."""
    if not enabled(c):
        return
    r = c.r
    c.artifact("award_date_decisions", decisions_sql(f"{r}awards_candidate"))
    c.artifact("award_date_guard", f"""SELECT id,rule,start_date,end_date,start_year,end_year,s kept_start_date,e kept_end_date,
        sy kept_start_year,ey kept_end_year FROM {r}award_date_decisions WHERE rule IS NOT NULL""")
    for rule in RULES:
        c.count("date_guard_" + rule, f"(SELECT id FROM {r}award_date_guard WHERE rule='{rule}') x")
    c.artifact("awards_candidate_before_date_guard", f"SELECT * FROM {r}awards_candidate")
    c.artifact("awards_candidate", f"""SELECT a.* EXCEPT(start_date,end_date,start_year,end_year),
        CASE WHEN x.id IS NULL THEN a.start_date ELSE x.kept_start_date END start_date,
        CASE WHEN x.id IS NULL THEN a.end_date ELSE x.kept_end_date END end_date,
        CASE WHEN x.id IS NULL THEN a.start_year ELSE x.kept_start_year END start_year,
        CASE WHEN x.id IS NULL THEN a.end_year ELSE x.kept_end_year END end_year
      FROM {r}awards_candidate_before_date_guard a LEFT JOIN {r}award_date_guard x ON x.id=a.id""")
    c.zero("DATE_GUARD_SAME_ROWS", f"""(SELECT id FROM {r}awards_candidate EXCEPT ALL SELECT id FROM {r}awards_candidate_before_date_guard)
      UNION ALL (SELECT id FROM {r}awards_candidate_before_date_guard EXCEPT ALL SELECT id FROM {r}awards_candidate)""")
    # only the grants with a rule changed, and only by emptying a field
    c.zero("DATE_GUARD_ONLY_EMPTIES", f"""SELECT a.id FROM {r}awards_candidate a JOIN {r}awards_candidate_before_date_guard b ON b.id=a.id
      LEFT JOIN {r}award_date_guard x ON x.id=a.id
      WHERE (x.id IS NULL AND NOT (a.start_date<=>b.start_date AND a.end_date<=>b.end_date AND a.start_year<=>b.start_year AND a.end_year<=>b.end_year))
         OR (a.start_date IS NOT NULL AND NOT a.start_date<=>b.start_date) OR (a.end_date IS NOT NULL AND NOT a.end_date<=>b.end_date)
         OR (a.start_year IS NOT NULL AND NOT a.start_year<=>b.start_year) OR (a.end_year IS NOT NULL AND NOT a.end_year<=>b.end_year)""")
