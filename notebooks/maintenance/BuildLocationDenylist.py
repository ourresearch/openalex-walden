# Databricks notebook source
# MAGIC %md
# MAGIC # Build the mega-work location denylist (oxjob #946)
# MAGIC
# MAGIC A **static snapshot** of the locations that make a work enormous, so `CreateLocationsMapped`
# MAGIC can drop them and `CreateWorksBase` can stop hiding the problem behind
# MAGIC `QUALIFY row_num <= 10`.
# MAGIC
# MAGIC **The rule, one predicate:** an `(work, endpoint)` group contributing **>= 100 locations** to
# MAGIC a single work is junk — many distinct items collapsed onto one merge key (a newspaper's every
# MAGIC issue, every CCDC deposition, the 107 AraPheno phenotypes of one GWAS paper). A work whose
# MAGIC 100+ locations come from 100+ *different* endpoints is the opposite shape — one item deposited
# MAGIC in many repositories — and is left alone. That distinction is what keeps the Higgs mass
# MAGIC measurement, the GBD studies and the autophagy guidelines out of this table.
# MAGIC
# MAGIC **Deletion is not a second rule.** Nothing here deletes anything. Works whose every location
# MAGIC is denylisted simply stop appearing in `openalex_works`, and `TrackDeletedWorks` ledgers them
# MAGIC through the normal #784 path. Works with something real left (the GWAS paper keeps its
# MAGIC crossref + pubmed + 3 repo copies) survive with correct locations.
# MAGIC
# MAGIC **Static on purpose.** 94.7% of the captured population is >2 years old — a frozen legacy
# MAGIC backfill, not a live firehose. Regrowth is ~6,400 locations/month from two sources (`datacite`
# MAGIC title-key collapse, which is #880's defect to fix at the key, and one Hungarian newspaper
# MAGIC endpoint, which is #881's endpoint decision). A self-updating MV would be a standing authority
# MAGIC to auto-delete works with no review; this is a bounded, auditable list instead.
# MAGIC
# MAGIC `mode=report` (the default) writes nothing and prints what a rebuild WOULD add — run it
# MAGIC quarterly, read the diff, then run `mode=build` if the additions look right.
# MAGIC
# MAGIC **Prune (oxjob #2710).** Adding is only half the rule. When a key fix splits a mega-work (#880, #1864), its
# MAGIC records get their own work ids, the rule no longer captures them, and a listed row would keep dropping a real
# MAGIC record for good: on 28 Nov 2026, 243,025 findable DataCite records (234K CCDC structures) were still dropped by
# MAGIC 8 Sep rows. `mode=prune` prints the rows that may leave; `mode=prune_apply` backs them up to a dated table and
# MAGIC deletes them. A row leaves only when ALL hold:
# MAGIC - it is this builder's own row (`group_n` set, endpoint not an `oxjob...` label): other jobs' rows on this
# MAGIC   table (hidden DOIs, takedowns, spam, moved repositories) are never touched;
# MAGIC - the rule no longer captures its record, and the record sits ALONE on its registry work id (any provenance), so
# MAGIC   a prune never restores a small collapse;
# MAGIC - no other row on the table lists the same record; its work id is no merge winner or loser and not deleted;
# MAGIC - a DataCite record is on DataCite's findable list (`findable_table`) and its DOI is on no served work: a
# MAGIC   record DataCite has hidden stays dropped (19,374 such 8 Sep rows on 28 Nov, mostly EMSL 10.25582).
# MAGIC Revert of a prune: `INSERT INTO location_denylist SELECT * FROM <the printed backup table>`.
# MAGIC
# MAGIC Counted from the **pre-filter** source (`locations_w_types`), never from
# MAGIC `locations_mapped` — otherwise the filter hides its own input, groups fall back under the
# MAGIC threshold, and the list oscillates.

# COMMAND ----------

dbutils.widgets.text("threshold", "100", "Locations from one endpoint that make a group junk")
dbutils.widgets.dropdown("mode", "report", ["report", "build", "prune", "prune_apply"],
                         "report / prune = print only; build adds rows; prune_apply backs up and removes rows")
dbutils.widgets.text("findable_table", "openalex.oxlane.oxjob1251_datacite_findable",
                     "DataCite findable DOIs (one lower-case `doi` column); prune keeps a DataCite record listed unless it is here")

THRESHOLD = int(dbutils.widgets.get("threshold"))
MODE = dbutils.widgets.get("mode")
FINDABLE = dbutils.widgets.get("findable_table").strip()

CATALOG = "openalex"
DENYLIST = f"{CATALOG}.works.location_denylist"

print(f"catalog:   {CATALOG}")
print(f"threshold: {THRESHOLD}")
print(f"mode:      {MODE}")

# COMMAND ----------

# The pre-filter population: live rows carrying the work_id the registry assigns them. Mirrors
# the `live` CTE in CreateLocationsMapped, including its (provenance, namespace, native_id) dedup.
# (The locations_stale sidecar was detached from the rebuild on 2026-09-11, oxjob #765.)
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW denylist_candidates AS
WITH t AS (
  SELECT provenance, native_id_namespace, native_id, endpoint_id
  FROM {CATALOG}.works.locations_w_types
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY provenance, native_id_namespace, native_id
    ORDER BY updated_date DESC) = 1
),
live_anchor AS (
  SELECT r.work_id, t.provenance, t.native_id_namespace, t.native_id,
         COALESCE(t.endpoint_id, t.provenance) AS src
  FROM t
  LEFT JOIN {CATALOG}.works.location_work_ids r
    ON  t.provenance          = r.provenance
    AND t.native_id_namespace = r.native_id_namespace
    AND t.native_id           = r.native_id
),
src AS (SELECT * FROM live_anchor),
grp AS (
  SELECT work_id, src, COUNT(*) AS group_n
  FROM src
  WHERE work_id IS NOT NULL
  GROUP BY work_id, src
  HAVING COUNT(*) >= {THRESHOLD}
)
SELECT s.provenance, s.native_id_namespace, s.native_id,
       s.work_id, s.src AS endpoint, g.group_n
FROM src s
JOIN grp g ON s.work_id = g.work_id AND s.src = g.src
""")

# COMMAND ----------

if MODE in ("prune", "prune_apply"):
    # The rows this builder wrote whose record the rule no longer captures and which now stand alone (header: Prune).
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW denylist_prune AS
    WITH own AS (
      SELECT * FROM {DENYLIST}
      WHERE group_n IS NOT NULL AND endpoint NOT LIKE 'oxjob%'
    ),
    held_elsewhere AS (
      SELECT DISTINCT provenance, native_id_namespace, native_id FROM {DENYLIST}
      WHERE group_n IS NULL OR endpoint LIKE 'oxjob%'
    ),
    reg AS (
      SELECT r.provenance, r.native_id_namespace, r.native_id, r.work_id
      FROM {CATALOG}.works.location_work_ids r
      LEFT SEMI JOIN own o
        ON r.provenance = o.provenance AND r.native_id_namespace <=> o.native_id_namespace AND r.native_id = o.native_id
    ),
    alone AS (
      SELECT work_id FROM {CATALOG}.works.location_work_ids
      WHERE work_id IN (SELECT work_id FROM reg)
      GROUP BY work_id HAVING COUNT(*) = 1
    ),
    blocked_ids AS (
      SELECT winner_work_id AS id FROM {CATALOG}.works.merged_work_ids
      UNION SELECT loser_work_id FROM {CATALOG}.works.merged_work_ids
      UNION SELECT id FROM {CATALOG}.works.merged_work_ids_map
      UNION SELECT merge_into_id FROM {CATALOG}.works.merged_work_ids_map
      UNION SELECT work_id FROM {CATALOG}.works.deleted_works
      UNION SELECT work_id FROM own
    ),
    -- DataCite checks as plain joins on just the listed DOIs: a NOT IN against every served DOI plans as a
    -- BroadcastNestedLoopJoin (null-aware anti join too big to broadcast) and ran for hours.
    dc_keys AS (
      SELECT DISTINCT lower(native_id) AS doi FROM own WHERE provenance = 'datacite'
    ),
    findable AS (
      SELECT DISTINCT f.doi FROM {FINDABLE} f LEFT SEMI JOIN dc_keys k ON k.doi = f.doi
    ),
    served_dois AS (
      SELECT DISTINCT d.doi FROM (
        SELECT lower(regexp_replace(doi, '^https://doi.org/', '')) AS doi
        FROM {CATALOG}.works.openalex_works WHERE doi IS NOT NULL
      ) d LEFT SEMI JOIN dc_keys k ON k.doi = d.doi
    )
    SELECT o.*, reg.work_id AS work_id_now
    FROM own o
    JOIN reg ON reg.provenance = o.provenance AND reg.native_id_namespace <=> o.native_id_namespace
            AND reg.native_id = o.native_id
    JOIN alone a ON a.work_id = reg.work_id
    LEFT ANTI JOIN denylist_candidates c
      ON c.provenance = o.provenance AND c.native_id_namespace <=> o.native_id_namespace AND c.native_id = o.native_id
    LEFT ANTI JOIN held_elsewhere h
      ON h.provenance = o.provenance AND h.native_id_namespace <=> o.native_id_namespace AND h.native_id = o.native_id
    LEFT ANTI JOIN blocked_ids b ON b.id = reg.work_id
    LEFT JOIN findable f ON o.provenance = 'datacite' AND f.doi = lower(o.native_id)
    LEFT JOIN served_dois s ON o.provenance = 'datacite' AND s.doi = lower(o.native_id)
    WHERE o.provenance <> 'datacite' OR (f.doi IS NOT NULL AND s.doi IS NULL)
    """)
    print(f"Listed locations the rule no longer captures, alone on their work id, free to leave: "
          f"{spark.table('denylist_prune').count():,}")
    display(spark.sql("""
        SELECT endpoint, provenance, COUNT(*) AS locations FROM denylist_prune
        GROUP BY endpoint, provenance ORDER BY locations DESC LIMIT 40
    """))
    if MODE == "prune":
        print("mode=prune — nothing written. Re-run with mode=prune_apply to back up and remove these rows.")
        dbutils.notebook.exit("prune-report-only")
    stamp = spark.sql("SELECT date_format(current_timestamp(), 'yyyyMMdd_HHmmss') AS t").first().t
    backup = f"{CATALOG}.transient.location_denylist_pruned_{stamp}"
    spark.sql(f"""CREATE TABLE {backup} AS
        SELECT provenance, native_id_namespace, native_id, work_id, endpoint, group_n, listed_at FROM denylist_prune""")
    n_backup = spark.table(backup).count()
    deleted = spark.sql(f"""
        MERGE INTO {DENYLIST} t USING {backup} b
          ON t.provenance = b.provenance AND t.native_id_namespace <=> b.native_id_namespace
         AND t.native_id = b.native_id AND t.endpoint = b.endpoint AND t.group_n IS NOT NULL
        WHEN MATCHED THEN DELETE
    """).collect()[0].num_deleted_rows
    print(f"Backed up {n_backup:,} rows to {backup}; deleted {deleted:,} from {DENYLIST}.")
    print(f"Revert: INSERT INTO {DENYLIST} SELECT * FROM {backup}")
    if deleted != n_backup:
        raise Exception(f"deleted {deleted:,} != backed up {n_backup:,}: check, then revert from {backup}")
    dbutils.notebook.exit(f"pruned {deleted}")

if spark.catalog.tableExists(DENYLIST):
    new_rows = spark.sql(f"""
        SELECT c.* FROM denylist_candidates c
        LEFT ANTI JOIN {DENYLIST} d
          ON  c.provenance          = d.provenance
          AND c.native_id_namespace = d.native_id_namespace
          AND c.native_id           = d.native_id
    """)
else:
    new_rows = spark.sql("SELECT * FROM denylist_candidates")

new_rows.createOrReplaceTempView("denylist_new")
print(f"Locations the rule captures that are not already listed: {spark.table('denylist_new').count():,}")
display(spark.sql("""
    SELECT endpoint, COUNT(*) AS locations, COUNT(DISTINCT work_id) AS works, MAX(group_n) AS biggest_group
    FROM denylist_new GROUP BY endpoint ORDER BY locations DESC LIMIT 40
"""))

# COMMAND ----------

if MODE != "build":
    print("mode=report — nothing written. Re-run with mode=build to add these rows.")
    dbutils.notebook.exit("report-only")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DENYLIST} (
    provenance          STRING NOT NULL,
    native_id_namespace STRING,
    native_id           STRING NOT NULL,
    work_id             BIGINT,
    endpoint            STRING,
    group_n             BIGINT,
    listed_at           TIMESTAMP NOT NULL
)
""")

inserted = spark.sql(f"""
    INSERT INTO {DENYLIST}
    SELECT provenance, native_id_namespace, native_id, work_id, endpoint, group_n, current_timestamp()
    FROM denylist_new
""").collect()[0].num_inserted_rows

total = spark.sql(f"SELECT COUNT(*) AS c FROM {DENYLIST}").collect()[0].c
works = spark.sql(f"SELECT COUNT(DISTINCT work_id) AS c FROM {DENYLIST}").collect()[0].c
print(f"Inserted {inserted:,} locations. Denylist now holds {total:,} locations across {works:,} works.")
