# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.60-py3-none-any.whl

# COMMAND ----------

# MAGIC %md
# MAGIC # The Language Archive: dry run of its first harvest through the Repo pipeline's own code (oxjob #3749)
# MAGIC
# MAGIC Before The Language Archive's held first harvest is released into `repositories/`, this reads its batch files
# MAGIC the way `repo_items` does (XML, rowTag `ns0:record`, the pipeline's schema, `fold_dc_wrapper`) and runs them
# MAGIC through `parse_repo_records`, `apply_initial_processing` and `finish_repo_enriched`, the functions of
# MAGIC `notebooks/ingest/Repo.py` under a stub `dlt` module (as `HalTeiCutoverDryRun.py`), then checks every record
# MAGIC against the harvest the fold planned from: each titled record reaches `repo_enriched` once, keyed
# MAGIC `language-archive:<native id>` (so it can mint on first sight: key longer than 20 characters, one map row per
# MAGIC key), with no DOI, PMID or arXiv id to route it elsewhere, a landing URL, its title and its Researchers.
# MAGIC Writes only `<out_prefix>_*` scratch tables. Raises when a check fails.

# COMMAND ----------

import os
import sys
import types

import pyspark.sql.functions as F

dbutils.widgets.text("files", "", "the batch files: a folder (s3:// or /Volumes) that holds repositories/<endpoint>/")
dbutils.widgets.text("expect", "openalex_dev.default.ox3749_harvest", "what the fold planned from: id, deleted, title")
dbutils.widgets.text("out_prefix", "openalex_dev.default.ox3749_dry", "scratch table prefix")
dbutils.widgets.text("manifest_sha256", "", "the held listing's hash (held_meta.json): the receipt names it")
dbutils.widgets.text("git_commit", "", "the walden commit this run's notebook and Repo.py come from (the receipt names it)")
FILES, EXPECT, OUT, SHA, COMMIT = (dbutils.widgets.get(k) for k in ("files", "expect", "out_prefix", "manifest_sha256",
                                                                     "git_commit"))
WHEEL = "openalex_dlt_utils-0.3.60"  # the %pip line above: the Repo pipeline's own (notebooks/ingest/Repo.py)
ENDPOINT = "vhz35xysfiosw3jk2ihs"
assert FILES and f"repositories/{ENDPOINT}" in FILES, "files must name the endpoint's folder"

# the Repo pipeline's Spark settings (as HalTeiCutoverDryRun.py)
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

_dlt = types.ModuleType("dlt")


def _decorator(*args, **kwargs):
    if args and callable(args[0]) and not kwargs:
        return args[0]
    return lambda f: f


for _name in ("table", "view", "expect", "expect_or_drop", "expect_all", "expect_or_fail"):
    setattr(_dlt, _name, _decorator)
for _name in ("create_streaming_table", "apply_changes", "create_auto_cdc_flow", "read_stream", "read"):
    setattr(_dlt, _name, lambda *a, **k: None)
sys.modules["dlt"] = _dlt
path = os.path.abspath(os.path.join(os.getcwd(), "../ingest/Repo.py"))
# the library Repo.py's own %pip line installs, at this commit: a dry run on another one tests other code
_pip = next((line for line in open(path) if "%pip install" in line), "")
if f"/{WHEEL}-" not in _pip:
    raise Exception(f"dry run not run: this notebook installs {WHEEL}, Repo.py at this commit installs "
                    f"{_pip.split('/')[-1].strip() or 'nothing'}; make the %pip line above and WHEEL Repo.py's")
repo = {"spark": spark, "dbutils": dbutils, "__name__": "language_archive_dry_run"}
exec(compile(open(path).read(), path, "exec"), repo)
print("loaded", path)

# COMMAND ----------

# review v7 (K7): what this run read, bound into the receipt: every file under FILES, by its path below
# repositories/<endpoint>/ and its size, hashed (la_fold.py night-a computes the same from FOLD/held_manifest.tsv)
import hashlib


def _ls(path):
    for f in dbutils.fs.ls(path):
        yield from (_ls(f.path) if f.isDir() else [f])


_rel = [(f.path.split(f"repositories/{ENDPOINT}/", 1)[1], f.size) for f in _ls(FILES) if f.path.endswith(".xml.gz")]
LISTING_SHA = hashlib.sha256("".join(f"{k}\t{n}\n" for k, n in sorted(_rel)).encode()).hexdigest()
print("files listed:", len(_rel), "listing sha256:", LISTING_SHA)

# repo_items, in batch: the same reader, schema and columns
items = (spark.read.format("xml").option("rowTag", "ns0:record").option("compression", "gzip")
         .option("recursiveFileLookup", "true")  # the harvester's <endpoint>/<yyyy>/<mm>/<dd>/ folders (Auto Loader recurses)
         .schema(repo["repository_schema"]).load(FILES)
         .withColumn("repository_id", F.regexp_extract(F.col("_metadata.file_path"), r"repositories/([^/]+)/", 1))
         .withColumn("ingested_at", F.col("_metadata.file_modification_time"))
         .transform(repo["fold_dc_wrapper"]))
print("files read:", len(items.inputFiles()))
items.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT}_items")
try:
    hosts = repo["read_endpoint_hosts"](spark)
except Exception as e:  # the registry is a Postgres connection not every principal may use
    # the re-key map only rewrites placeholder ids (oai:localhost:..., oai::...); the archive's ids carry their real
    # host, so its own registry row is all that applies (checked below: no id re-keyed)
    print("endpoint registry not readable here:", str(e)[:160])
    from openalex.dlt.oai_ids import endpoint_hosts
    hosts = endpoint_hosts([(ENDPOINT, "https://archive.mpi.nl/oai2")])
print("hosts for the endpoint:", hosts.get(ENDPOINT))
parsed = repo["parse_repo_records"](spark.table(f"{OUT}_items"), hosts)
parsed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT}_parsed")
enriched = repo["finish_repo_enriched"](repo["apply_initial_processing"](
    spark.table(f"{OUT}_parsed"), "repo", repo["walden_works_schema_with_raw_type"]))
# review v29: the abstract too, as this code cleans it (work/held_audit.py reads both texts against the hidden names)
(enriched.select("native_id", "endpoint_id", "title", "abstract", "merge_key", "ids", "urls", "authors", "type", "published_date",
                 "updated_date", "set_spec", "_change_type")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT}_enriched"))

# COMMAND ----------

# review v7 (K7): walden cleans display titles after keying (clean_title: entities, mojibake, tags, a final note
# mark), so the expected title is compared once cleaned the same way (the 19 Dec batch: 33 such, all "&amp;", a
# Latin-1 reading of UTF-8, or a final "*")
from openalex.dlt.text_clean import clean_title
spark.udf.register("la_clean_title", lambda t: clean_title(t), "string")
MAX_ABSTRACT = int(repo["MAX_ABSTRACT_LENGTH"])
MARK = "participants: anonymised"  # oxjob 3749: the harvester's mark on a record that hides someone (the tree cell reads it)
checks = spark.sql(f"""
WITH want AS (SELECT id, title, datestamp, sets, creators FROM {EXPECT}
              WHERE NOT deleted AND LENGTH(TRIM(COALESCE(title, ''))) > 0),
e AS (SELECT * FROM {OUT}_enriched WHERE endpoint_id = '{ENDPOINT}')
SELECT
  (SELECT COUNT(*) FROM {OUT}_items) AS item_rows,
  (SELECT COUNT(*) FROM {OUT}_items WHERE `ns0:header`.`ns0:identifier` IS NULL) AS items_without_id,
  -- every record of the harvest read by repo_items' reader (its rowTag and prefixes), deleted ones included
  (SELECT COUNT(*) FROM {EXPECT} x LEFT ANTI JOIN {OUT}_items i ON i.`ns0:header`.`ns0:identifier` = x.id) AS records_not_read,
  (SELECT COUNT(*) FROM {OUT}_items WHERE `ns0:metadata` IS NOT NULL AND `ns0:metadata`.`ns1:dc`.`dc:title` IS NULL) AS items_metadata_without_title,
  -- review v26: the mark the tree cell reads in dc:relation, record by record as planned (a record that hides
  -- someone and reads unmarked would credit its study's people)
  (SELECT COUNT(*) FROM {OUT}_items i JOIN {EXPECT} x ON x.id = i.`ns0:header`.`ns0:identifier`
     WHERE ARRAY_CONTAINS(COALESCE(i.`ns0:metadata`.`ns1:dc`.`dc:relation`, ARRAY()), '{MARK}')
       <> ARRAY_CONTAINS(COALESCE(x.relation, ARRAY()), '{MARK}')) AS mark_differs,
  (SELECT COUNT(*) FROM {OUT}_items WHERE ARRAY_CONTAINS(COALESCE(`ns0:metadata`.`ns1:dc`.`dc:relation`, ARRAY()), '{MARK}')) AS items_marked,
  (SELECT COUNT(*) FROM {OUT}_items WHERE repository_id <> '{ENDPOINT}') AS items_other_endpoint,
  (SELECT COUNT(*) FROM {OUT}_parsed) AS parsed_rows,
  (SELECT COUNT(*) FROM {OUT}_parsed p LEFT ANTI JOIN {OUT}_items i ON i.`ns0:header`.`ns0:identifier` = p.native_id)
     AS parsed_rekeyed,
  (SELECT COUNT(*) FROM e) AS enriched_rows,
  (SELECT COUNT(*) FROM want) AS titled_expected,
  (SELECT COUNT(*) FROM want w LEFT ANTI JOIN e ON e.native_id = w.id) AS titled_not_enriched,
  (SELECT COUNT(*) FROM e LEFT ANTI JOIN want w ON w.id = e.native_id) AS enriched_not_expected,
  (SELECT COUNT(*) FROM (SELECT native_id FROM e GROUP BY 1 HAVING COUNT(*) > 1)) AS enriched_ids_twice,
  -- review v7: one record twice in the batch (a page sent again) is one record; only copies that differ fail
  (SELECT COUNT(*) FROM (SELECT native_id FROM e GROUP BY 1 HAVING COUNT(DISTINCT md5(to_json(named_struct('t', title,
     'a', authors, 's', set_spec, 'd', updated_date, 'u', urls, 'k', merge_key)))) > 1)) AS enriched_ids_differing,
  (SELECT COUNT(*) FROM e WHERE NOT (merge_key.title_author <=> CONCAT('language-archive:', native_id))) AS key_not_own,
  (SELECT COUNT(*) FROM e WHERE NOT LENGTH(merge_key.title_author) > 20) AS key_20_or_shorter,
  (SELECT COUNT(*) FROM e WHERE merge_key.doi IS NOT NULL OR merge_key.pmid IS NOT NULL OR merge_key.arxiv IS NOT NULL) AS stronger_id,
  (SELECT COUNT(*) FROM e WHERE NOT COALESCE(EXISTS(urls, u -> u.url IS NOT NULL), FALSE)) AS no_url,
  -- what the record says, as walden reads it: its parents in order, its day, and its Researchers (no one added or lost)
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id WHERE NOT (COALESCE(e.set_spec, ARRAY()) <=> COALESCE(w.sets, ARRAY()))) AS sets_differ,
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id WHERE NOT (e.updated_date <=> CAST(CAST(w.datestamp AS TIMESTAMP) AS DATE))) AS day_differs,
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id WHERE SIZE(COALESCE(e.authors, ARRAY())) <> SIZE(COALESCE(w.creators, ARRAY()))) AS people_count_differs,
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id
     WHERE NOT (TRANSFORM(COALESCE(e.authors, ARRAY()), a -> a.name) <=> COALESCE(w.creators, ARRAY()))) AS names_differ,
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id WHERE NOT (TRIM(e.title) <=> TRIM(w.title))) AS title_cleaned,
  (SELECT COUNT(*) FROM e JOIN want w ON w.id = e.native_id WHERE NOT (TRIM(e.title) <=> TRIM(la_clean_title(w.title)))) AS title_differs,
  (SELECT COUNT(*) FROM e JOIN (SELECT DISTINCT TRIM(title) AS t FROM openalex.system.bad_titles) b ON b.t = TRIM(e.title)) AS bad_title,
  (SELECT COUNT(*) FROM e WHERE SIZE(authors) > 0) AS with_authors,
  (SELECT COUNT(*) FROM e WHERE LENGTH(abstract) > 0) AS with_abstract,
  -- how many read otherwise than the record's first description, cut as Repo.py cuts it (informative)
  (SELECT COUNT(*) FROM e JOIN {OUT}_items i ON i.`ns0:header`.`ns0:identifier` = e.native_id WHERE LENGTH(e.abstract) > 0
     AND NOT (e.abstract <=> SUBSTRING(i.`ns0:metadata`.`ns1:dc`.`dc:description`[0], 1, {MAX_ABSTRACT}))) AS abstract_cleaned,
  (SELECT COUNT(*) FROM {OUT}_items WHERE SIZE(`ns0:metadata`.`ns1:dc`.`dc:creator`) > 0) AS items_with_creator
""").first().asDict()
print(checks)
for q in (f"SELECT type, COUNT(*) AS n FROM {OUT}_enriched GROUP BY 1 ORDER BY 2 DESC",
          f"SELECT e.native_id, e.title, w.title AS expected FROM {OUT}_enriched e JOIN {EXPECT} w ON w.id = e.native_id "
          f"WHERE NOT (TRIM(e.title) <=> TRIM(la_clean_title(w.title))) LIMIT 10",
          f"SELECT id FROM {EXPECT} w WHERE NOT deleted AND LENGTH(TRIM(COALESCE(title, ''))) > 0 "
          f"AND id NOT IN (SELECT native_id FROM {OUT}_enriched) LIMIT 10",
          f"SELECT e.native_id, TRANSFORM(e.authors, a -> a.name) AS names, w.creators FROM {OUT}_enriched e "
          f"JOIN {EXPECT} w ON w.id = e.native_id WHERE NOT (TRANSFORM(COALESCE(e.authors, ARRAY()), a -> a.name) "
          f"<=> COALESCE(w.creators, ARRAY())) LIMIT 10"):
    print(q)
    for r in spark.sql(q).collect():
        print("  ", r.asDict())
checks["no_items"] = int(checks["item_rows"] == 0)
# review v7 (K7): the names and the titles are hard checks too
bad = {k: checks[k] for k in ("no_items", "items_without_id", "records_not_read", "sets_differ", "day_differs",
                              "people_count_differs", "names_differ", "title_differs", "parsed_rekeyed",
                              "items_other_endpoint", "titled_not_enriched", "enriched_not_expected",
                              # review v17: the rewrite titles every record that has metadata (dc-18 on)
                              "items_metadata_without_title", "mark_differs",
                              "enriched_ids_differing", "key_not_own", "key_20_or_shorter", "stronger_id", "no_url")
       if checks[k]}
if len(items.inputFiles()) != len(_rel):
    bad["files_read_not_listed"] = abs(len(items.inputFiles()) - len(_rel))
# the receipt la_fold.py night-a reads: which held listing this ran on, and whether it passed
import datetime
receipt = {**checks, "manifest_sha256": SHA, "files": FILES, "listing_sha256": LISTING_SHA, "files_listed": len(_rel),
           "git_commit": COMMIT, "wheel": WHEEL, "expect": EXPECT, "passed": not bad,
           "ran_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")}
spark.createDataFrame([receipt]).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{OUT}_checks")
if bad:
    raise Exception(f"dry run failed: {bad}")
print("dry run passed")
