# Databricks notebook source
# MAGIC %md
# MAGIC # Refresh ORCID records (oxjob #1715, 13 Dec 2026)
# MAGIC
# MAGIC Keeps `openalex.authors.oxjob1374_orcid_records` current for the ORCID iDs that works print. Two readers need an iD's
# MAGIC name there: `CreateAuthorObservedOrcids` (a deposit's ORCID counts only when the seat's name fits the ORCID record's
# MAGIC name, gap B) and `MatchAuthors` (the same-name guard, #1991). The table was loaded once, on 26 Sep 2026 (#1374,
# MAGIC 30.8M records), so a person who registered later, or made their name public later, kept a profile without an ORCID
# MAGIC and could not claim it (ZD 29323, 29753, 29783; 2,091 profiles on 13 Dec).
# MAGIC
# MAGIC Each day, before `Create_Author_Observed_Orcids`:
# MAGIC 1. take every iD printed on a seat whose row is missing, came back as an error page, or has no public name
# MAGIC    (104K iDs on 13 Dec, about half of them again every day: no public name, a deactivated record or a typo);
# MAGIC 2. read those records from our own copy of ORCID's public data, `s3://openalex-ingest/orcid/summaries/<last 3>/<iD>.xml`
# MAGIC    (the volume `openalex.authors.orcid_files`), which openalex-ingest's `orcid.py` syncs every night (~05:00 UTC); parse
# MAGIC    them as #1374's loader did, same columns (~4 minutes for 104K iDs);
# MAGIC 3. MERGE: insert new records, replace a row only with a later version of the record.
# MAGIC
# MAGIC It never deletes a row and never blanks a name. Records that already have a name are not re-read, so their works lists
# MAGIC stay as of 26 Sep (a full reload is #1374's `load_orcid_summaries.py`). If a read fails the table stays as it was, and the
# MAGIC Authors job goes on either way (`run_if: ALL_DONE`).
# MAGIC Undo: `RESTORE TABLE openalex.authors.oxjob1374_orcid_records TO VERSION AS OF <the version before>`.

# COMMAND ----------

dbutils.widgets.text("table", "openalex.authors.oxjob1374_orcid_records")
dbutils.widgets.text("staged", "openalex.authors.orcid_records_refresh")
dbutils.widgets.text("files", "/Volumes/openalex/authors/orcid_files/summaries")
dbutils.widgets.text("merge", "true")
TABLE = dbutils.widgets.get("table")
STAGED = dbutils.widgets.get("staged")
FILES = dbutils.widgets.get("files").rstrip("/")
MAX_BYTES = 30_000_000  # the parser holds a file in memory; 2 printed iDs on 13 Dec are larger and stay without a name
MERGE = dbutils.widgets.get("merge").lower() == "true"

# COMMAND ----------

# 1. The printed iDs with no named row. author_orcid_seats is the last build (Create_Author_Observed_Orcids rebuilds it after
#    this task), so the works stamped in the last four days are read too: an iD first printed last night is here today.
import time

t0 = time.time()
wanted = spark.sql(f"""
WITH printed AS (
  SELECT UPPER(RIGHT(TRIM(raw_orcid), 19)) AS orcid FROM openalex.authors.author_orcid_seats
  UNION
  SELECT UPPER(RIGHT(TRIM(o), 19)) AS orcid
  FROM (SELECT explode(authorships.raw_orcid) AS o FROM openalex.works.openalex_works
        WHERE updated_date >= current_timestamp() - INTERVAL 4 DAYS)
  WHERE o IS NOT NULL
)
SELECT p.orcid
FROM printed p
LEFT ANTI JOIN (
  SELECT orcid FROM {TABLE}
  WHERE parse_status = 'ok' AND COALESCE(family, given, credit) IS NOT NULL
) r ON r.orcid = p.orcid
WHERE p.orcid RLIKE '^[0-9]{{4}}-[0-9]{{4}}-[0-9]{{4}}-[0-9]{{3}}[0-9X]$'
""").toPandas()["orcid"].tolist()
print(f"{len(wanted):,} printed iDs with no named row ({time.time() - t0:.0f}s)")
assert len(wanted) < 400_000, (f"{len(wanted):,} printed iDs have no named row (104K on 13 Dec 2026): {TABLE} looks emptied. "
                               "Restore it, or reload it with #1374's load_orcid_summaries.py.")

# COMMAND ----------

# 2. Read and parse their records, through the volume `orcid_files` (our S3 copy): an iD with no file (a typo, a record
#    ORCID never published) is a status here, where a missing path would fail a Spark read of the bucket.
import math
import pandas as pd
import xml.etree.ElementTree as ET
from pyspark.sql import functions as F, types as T

STR, INT, LNG = T.StringType(), T.IntegerType(), T.LongType()


def S(fields):
    return T.StructType([T.StructField(n, t, True) for n, t in fields])


EXT = T.ArrayType(S([("type", STR), ("value", STR), ("normalized", STR), ("relationship", STR)]))
SRC = [("source_name", STR), ("source_client_id", STR), ("source_orcid", STR), ("assertion_origin_orcid", STR),
       ("assertion_origin_client_id", STR)]
WORK = S([("group_idx", INT), ("put_code", LNG), ("display_index", INT)] + SRC +
         [("work_type", STR), ("title", STR), ("journal_title", STR), ("pub_year", INT), ("created_date", STR),
          ("last_modified", STR), ("ext_ids", EXT), ("group_ext_ids", EXT)])
AFF = S([("kind", STR), ("org", STR), ("dept", STR), ("role", STR), ("start_year", INT), ("end_year", INT),
         ("disamb_id", STR), ("disamb_source", STR), ("city", STR), ("country", STR)] + SRC)
SCHEMA = S([("orcid", STR), ("folder", STR), ("parse_status", STR), ("claimed", STR), ("created", STR),
            ("record_last_modified", STR), ("given", STR), ("family", STR), ("credit", STR), ("name_visibility", STR),
            ("other_names", T.ArrayType(STR)), ("person_ext_ids", EXT), ("affiliations", T.ArrayType(AFF)),
            ("works", T.ArrayType(WORK)), ("file_bytes", LNG)])


def parse(path, content):
    """One ORCID v3.0 summary file -> a row of the table (#1374's load_orcid_summaries.py, plus the iD check)."""
    oid = path.rsplit("/", 1)[-1][:-4]
    base = dict(orcid=oid, folder=path.rsplit("/", 2)[-2], file_bytes=len(content))
    try:
        root = ET.fromstring(content)
    except Exception as e:
        return dict(base, parse_status="xml_error:" + str(e)[:80])

    def L(e):
        return e.tag.rsplit("}", 1)[-1]

    def ch(e, *names):
        for n in names:
            if e is None:
                return None
            e = next((c for c in e if L(c) == n), None)
        return e

    def it(e):
        return list(e) if e is not None else []

    def tx(e, *names):
        e = ch(e, *names) if names else e
        return (e.text.strip() or None) if e is not None and e.text else None

    def yr(e):
        v = tx(e, "year")
        return int(v) if v and v.isdigit() else None

    def src(e):
        s = ch(e, "source")
        return dict(source_name=tx(s, "source-name"), source_client_id=tx(s, "source-client-id", "path"),
                    source_orcid=tx(s, "source-orcid", "path"),
                    assertion_origin_orcid=tx(s, "assertion-origin-orcid", "path"),
                    assertion_origin_client_id=tx(s, "assertion-origin-client-id", "path"))

    def exts(e):
        return [dict(type=tx(x, "external-id-type"), value=tx(x, "external-id-value"),
                     normalized=tx(x, "external-id-normalized"), relationship=tx(x, "external-id-relationship"))
                for x in it(e) if L(x) == "external-id"]

    if L(root) != "record":
        return dict(base, parse_status="not_record:" + L(root))
    inside = tx(ch(root, "orcid-identifier"), "path")
    if inside != oid:  # a file saved under the wrong name would give one person another's name
        return dict(base, parse_status=f"other_record:{inside}")
    hist, person, acts = ch(root, "history"), ch(root, "person"), ch(root, "activities-summary")
    name = ch(person, "name")
    others = [tx(o, "content") for o in it(ch(person, "other-names")) if L(o) == "other-name"]
    pext = [dict(type=tx(x, "external-id-type"), value=tx(x, "external-id-value"), normalized=None,
                 relationship=tx(x, "external-id-relationship"))
            for x in it(ch(person, "external-identifiers")) if L(x) == "external-identifier"]
    affs = []
    for kind in ("employments", "educations", "qualifications", "invited-positions", "distinctions", "memberships", "services"):
        for g in it(ch(acts, kind)):
            for s in g:
                if not L(s).endswith("-summary"):
                    continue
                org = ch(s, "organization")
                d = ch(org, "disambiguated-organization")
                affs.append(dict(kind=kind, org=tx(org, "name"), dept=tx(s, "department-name"), role=tx(s, "role-title"),
                                 start_year=yr(ch(s, "start-date")), end_year=yr(ch(s, "end-date")),
                                 disamb_id=tx(d, "disambiguated-organization-identifier"),
                                 disamb_source=tx(d, "disambiguation-source"),
                                 city=tx(org, "address", "city"), country=tx(org, "address", "country"), **src(s)))
    works = []
    for gi, g in enumerate(x for x in it(ch(acts, "works")) if L(x) == "group"):
        gext = exts(ch(g, "external-ids"))
        for w in g:
            if L(w) != "work-summary":
                continue
            pc, di = w.get("put-code"), w.get("display-index")
            works.append(dict(group_idx=gi, put_code=int(pc) if pc and pc.isdigit() else None,
                              display_index=int(di) if di and di.lstrip("-").isdigit() else None,
                              work_type=tx(w, "type"), title=tx(w, "title", "title"), journal_title=tx(w, "journal-title"),
                              pub_year=yr(ch(w, "publication-date")), created_date=tx(w, "created-date"),
                              last_modified=tx(w, "last-modified-date"), ext_ids=exts(ch(w, "external-ids")),
                              group_ext_ids=gext, **src(w)))
    return dict(base, parse_status="ok", claimed=tx(hist, "claimed"), created=tx(hist, "submission-date"),
                record_last_modified=tx(hist, "last-modified-date"), given=tx(name, "given-names"),
                family=tx(name, "family-name"), credit=tx(name, "credit-name"),
                name_visibility=name.get("visibility") if name is not None else None,
                other_names=[o for o in others if o], person_ext_ids=pext, affiliations=affs, works=works)


def read(orcid):
    """The row for one iD; parse_status says why when there is no record (no_file, too_big, not_record:error, ...)."""
    path = f"{FILES}/{orcid[-3:]}/{orcid}.xml"
    for attempt in range(4):
        try:
            with open(path, "rb") as f:
                content = f.read(MAX_BYTES + 1)
            break
        except FileNotFoundError:
            return dict(orcid=orcid, folder=orcid[-3:], parse_status="no_file")
        except OSError:  # a storage hiccup: three more tries, then fail the task (the table stays as it was)
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
    if len(content) > MAX_BYTES:
        return dict(orcid=orcid, folder=orcid[-3:], parse_status="too_big", file_bytes=len(content))
    return parse(path, content)


def read_all(batches):
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(16) as pool:  # a file takes ~1 s to open through the volume, so the wait is what to share
        for batch in batches:
            ids = batch["orcid"].tolist()
            for i in range(0, len(ids), 20):
                rows = [[r.get(c) for c in SCHEMA.names] for r in pool.map(read, ids[i:i + 20])]
                yield pd.DataFrame(rows, columns=SCHEMA.names, dtype=object)  # object: a missing list stays None, not NaN


t0 = time.time()
(spark.createDataFrame(pd.DataFrame({"orcid": wanted}), "orcid string")
 .repartition(max(1, math.ceil(len(wanted) / 250)))
 .mapInPandas(read_all, SCHEMA)
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGED))
n, ok, named = spark.table(STAGED).agg(
    F.countDistinct("orcid"), F.count_if(F.col("parse_status") == "ok"),
    F.count_if(F.coalesce("family", "given", "credit").isNotNull())).first()
print(f"{len(wanted):,} iDs looked up: {ok:,} records, {named:,} with a name ({time.time() - t0:.0f}s)")
display(spark.table(STAGED).groupBy("parse_status").count().orderBy(F.desc("count")))
assert n == len(wanted), f"{n:,} iDs came back of {len(wanted):,}: the table is left as it was"
assert not wanted or ok > 0.3 * n, f"only {ok:,} of {n:,} files read as records (76% on 13 Dec) from {FILES}: the table is left as it was"

# COMMAND ----------

# 3. MERGE. Only a row without a name is replaced, by a later version of its record; error pages change nothing.
if MERGE:
    m = spark.sql(f"""
    MERGE INTO {TABLE} t
    USING (SELECT * FROM {STAGED} WHERE parse_status = 'ok') s ON t.orcid = s.orcid
    WHEN MATCHED AND COALESCE(t.family, t.given, t.credit) IS NULL
                 AND (t.parse_status <> 'ok' OR s.record_last_modified > COALESCE(t.record_last_modified, '')) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """).first()
    print(f"merged into {TABLE}: {m['num_inserted_rows']:,} new records, {m['num_updated_rows']:,} updated")

# COMMAND ----------

# 4. Say so when the copy we read has itself gone stale. The MERGE above stands (its records are true, only late), the task fails
#    so somebody looks, and the Authors job goes on. Every day some printed iD without a name changes its record, so the
#    newest change among the records just read shows how far openalex-ingest's nightly sync has come.
newest, days = spark.sql(f"""
SELECT MAX(record_last_modified), DATEDIFF(current_date(), TO_DATE(LEFT(MAX(record_last_modified), 10)))
FROM {STAGED} WHERE parse_status = 'ok'""").first()
print(f"newest record read: last modified {newest} ({days} days ago)")
assert not wanted or (days is not None and days <= 5), (f"the newest ORCID record in our copy is {days} days old ({newest}): openalex-ingest's nightly sync "
                   "(orcid.py summaries) looks stopped, and people who registered since get no ORCID on their profile. Rerun it.")

dbutils.notebook.exit(f"{len(wanted):,} iDs looked up: {ok:,} records, {named:,} with a name; newest change {newest}")
