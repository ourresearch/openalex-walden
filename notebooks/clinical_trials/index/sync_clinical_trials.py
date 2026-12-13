"""Publish clinical trials to Elasticsearch (oxjob #3261): changed documents, redirects, then verified deletes.

Copied in meaning from Nightly Grants' lib/sync_awards.py, without its runtime: the worker-side bulk writer, scan-based
observation of the live index, a document resent when it is new, changed since the last good run, or its stored
updated_date differs (a generation check on every document, every night), redirects written and verified exactly, a
public reverse gate on deletes (a doc leaves only when gold says the trial is GONE or REDIRECTED), the 5% delete fuse,
and full verification after each write.

Added for trials:
- The index is the one the read alias `clinical-trials` points at, so a rebuild (v2) moves the alias and the sync
  follows with no code change.
- The sync refuses to write unless the live mapping and settings equal the ones generated from the contract
  (trials_mapping.py), the index's `_meta.contract_sha256` is the contract gold was projected from, and gold's schema
  names nothing the contract doesn't (the mapping is also `dynamic: strict`, so Elasticsearch refuses such a field).
  One exception, checked the same way after: when the contract only added fields (or changed no mapped field), the
  first run whose gold carries it puts them on the live index in place (check_index(upgrade=True)).
- Gold's api, entity and alias tables are read at one pinned version each, so a delete or redirect is authorized by
  the same generation the documents come from.
- A document is sent when it is new, its updated_date moved, or its payload hash differs from the one last sent to
  this index (a ledger), so a change that forgot to move updated_date still goes out.
- Every value of a list the contract closes (statuses, treatment types, contributor roles, phases: `enum` in
  fields.json) must be on it, so a value an older contract had can't be published under a newer one.
- A canary (prohibited text planted in bronze) must not be in any projected document (literal, case-insensitive,
  every document every night, before any write), nor in the canary trial's stored document afterwards.
- No projected document may hold an email-shaped string (contract v2.1): checked on every document before any write.
- Redirects are checked before any write: one target per old id, never itself, never another old id, always a trial
  in this generation, and no old id is also a live trial. Besides merged-away R IDs they hold the numbers a registry
  itself retired for a trial (ClinicalTrials.gov's nctIdAliases: trial_lookup kind 'alias'), keyed as the API reads
  them: `<ids key>:<number in capitals>` (`nct:NCT00000123`). A night that would drop many of those refuses
  (REGISTRY_ALIAS_FUSE), so a fetch that stops returning them can't quietly break the redirects.

Modes: 'observe' (scan, stage, check; write nothing to search) and 'elasticsearch'.
"""
import json

import trials_mapping as tm

PARTITIONS = 8                                   # one primary shard: few concurrent bulk streams
ID_PREFIX = "https://openalex.org/R"
REGISTRY_ID = "^[a-z][a-z0-9_-]*:[A-Z0-9][A-Z0-9/._-]*$"    # a retired registry number's redirect id, as the API looks it up
GOLD_INPUTS = ("api", "entities", "aliases", "lookup")


def pinned_versions(build, need=("api", "entities", "lookup")):
    """{<key>_version: Delta version} of gold's inputs, as a trial_build_runs row (a dict) records them (trial_lookup's is
    in `details`). Refuses a build that doesn't record one in `need`: the current version may come from a later build that
    failed. Another missing one is left out, and the sync then pins the one current at its start."""
    out = {f"{k}_version": int(build[f"{k}_table_version"]) for k in GOLD_INPUTS if build.get(f"{k}_table_version") is not None}
    read = (json.loads(build.get("details") or "{}").get("gold") or {}).get("input_versions") or {}
    if read.get("trial_lookup") is not None:
        out["lookup_version"] = int(read["trial_lookup"])
    missing = [k for k in need if f"{k}_version" not in out]
    require(not missing, f"GOLD_VERSIONS_NOT_RECORDED: build {build.get('run_id')} has no version for {missing}")
    return out


class SyncError(RuntimeError):
    pass


def require(ok, code):
    if not ok:
        raise SyncError(code)


def partition_writer(host, index, mode, deleting=False):
    """Runs on each worker over its partition (sync_awards.partition_writer, same meaning)."""
    def write(rows):
        from elasticsearch import Elasticsearch, helpers
        import json as _json
        client = Elasticsearch(hosts=[host], request_timeout=180, max_retries=3, retry_on_timeout=True)
        submitted = [0]

        def actions():
            for row in rows:
                if mode == "docs":
                    a = {"_op_type": "index", "_index": index, "_id": row.id, "_source": _json.loads(row.document_json)}
                elif mode == "redirects":
                    a = {"_op_type": "index", "_index": index, "_id": row.id,
                         "_source": {"id": row.id, "merge_into_id": row.merge_into_id}}
                elif mode == "delete":
                    a = {"_op_type": "delete", "_index": index, "_id": row.id}
                else:
                    raise RuntimeError("UNKNOWN_WRITE_MODE: " + str(mode))
                submitted[0] += 1
                yield a
        acknowledged = 0
        # max_retries: documents refused with 429 (a busy shard) are retried with backoff before anything counts as failed
        for ok, info in helpers.streaming_bulk(client, actions(), chunk_size=200, raise_on_error=False,
                                               raise_on_exception=True, max_chunk_bytes=20 * 1024 * 1024,
                                               max_retries=5, initial_backoff=2, max_backoff=60):
            op = next(iter(info.values()))
            if not ok and not (deleting and op.get("status") == 404):
                raise RuntimeError("BULK_FAILED: " + repr(info)[:2000])
            acknowledged += 1
        if acknowledged != submitted[0]:
            raise RuntimeError(f"INCOMPLETE_BULK_RESPONSE: submitted {submitted[0]} acknowledged {acknowledged}")
    return write


class Sync:
    """One run. cfg keys: api_table, aliases_table, entities_table, lookup_table (bare names), api_version,
    entities_version, aliases_version, lookup_version (Delta versions to pin; None = the version current at the start),
    runs_table, ledger_table, work_prefix (artifact tables, replaced each run; a build uses its own), read_alias, redirect_index,
    write_redirects (False for a rebuild: only the nightly writes redirects), secret_scope, secret_key, mode,
    first_watermark, delete_fuse (share), canary, canary_nct (the real trial whose bronze prose carries the canary),
    gold_run_id."""

    def __init__(self, spark, dbutils, cfg, run_id):
        from elasticsearch import Elasticsearch, helpers
        self.spark, self.cfg, self.run_id, self.helpers = spark, cfg, run_id, helpers
        self.host = dbutils.secrets.get(scope=cfg["secret_scope"], key=cfg["secret_key"])
        self.client = Elasticsearch(hosts=[self.host], request_timeout=180, max_retries=3, retry_on_timeout=True)
        self.w = cfg["work_prefix"]                       # artifact tables, replaced every run
        self.counts, self.versions = {}, {}
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {cfg['runs_table']} (run_id STRING, index_name STRING, read_alias STRING,
            started_at TIMESTAMP, finished_at TIMESTAMP, status STRING, mode STRING, watermark STRING, gold_run_id STRING,
            api_table_version BIGINT, entities_table_version BIGINT, aliases_table_version BIGINT, contract_sha256 STRING,
            counts STRING, error STRING)""")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg['ledger_table']} (index_name STRING, id STRING, doc_hash BIGINT)")
        self.index = self.alias_target()
        for key in GOLD_INPUTS:                            # pin every gold input once, for the whole run
            v = cfg.get(f"{key}_version")
            if v is None:
                v = spark.sql(f"DESCRIBE HISTORY {cfg[key + '_table']} LIMIT 1").collect()[0].version
            self.versions[key] = int(v)
        self.counts["lookup_version"] = self.versions["lookup"]   # the runs table has columns for the other three

    # -- helpers ---------------------------------------------------------------------------------------------------
    def t(self, key):
        """A gold input at its pinned version."""
        return f"{self.cfg[key + '_table']} VERSION AS OF {self.versions[key]}"

    def alias_target(self):
        aliased = list(self.client.indices.get_alias(name=self.cfg["read_alias"]).keys())
        require(len(aliased) == 1, f"READ_ALIAS_NOT_ONE_INDEX: {self.cfg['read_alias']} -> {aliased}")
        return aliased[0]

    def sql(self, q):
        return self.spark.sql(q)

    def table(self, name, q):
        full = self.w + name
        self.sql(f"CREATE OR REPLACE TABLE {full} AS {q}")
        return full

    def count(self, name, full):
        n = self.sql(f"SELECT count(*) n FROM {full}").collect()[0].n
        self.counts[name] = n
        return n

    def zero(self, code, q):
        rows = self.sql(q).limit(5).collect()
        require(not rows, f"{code}: {[r.asDict() for r in rows]}")

    def write(self, q, index, mode, deleting=False):
        require(self.cfg["mode"] == "elasticsearch", "SEARCH_WRITE_IN_OBSERVE_MODE")
        self.sql(q).repartition(PARTITIONS).foreachPartition(partition_writer(self.host, index, mode, deleting))

    def refresh(self, index):
        shards = self.client.indices.refresh(index=index).get("_shards", {})
        require("failed" in shards and not shards["failed"], "REFRESH_FAILED_OR_INCOMPLETE")

    def observe(self, index, kind, batch=100_000):
        """Full scroll of an index into a work table (helpers.scan raises on failed shards)."""
        name = self.w + "observed_" + kind
        schema = "id STRING, updated_date STRING" if kind == "docs" else "id STRING, merge_into_id STRING"
        src = ["updated_date"] if kind == "docs" else ["id", "merge_into_id"]
        rows, first = [], True

        def flush():
            nonlocal rows, first
            self.spark.createDataFrame(rows, schema).write.mode("overwrite" if first else "append").saveAsTable(name)
            rows, first = [], False
        for hit in self.helpers.scan(self.client, index=index, query={"query": {"match_all": {}}, "_source": src},
                                     size=5000, scroll="5m", raise_on_error=True):
            s = hit.get("_source") or {}
            if kind == "docs":
                rows.append((hit["_id"], s.get("updated_date")))
            else:
                require(s.get("id") == hit["_id"], "REDIRECT_DOCUMENT_ID_MISMATCH")
                rows.append((hit["_id"], s.get("merge_into_id")))
            if len(rows) >= batch:
                flush()
        flush()
        return name

    # -- the run ---------------------------------------------------------------------------------------------------
    def check_index(self, contract_sha, upgrade=False):
        """The live mapping and settings must be exactly the generated ones, built from the contract gold was projected
        from, and gold's schema must name nothing the contract doesn't. With `upgrade`, a live mapping that lacks only
        fields the contract added (or only its `_meta`) is brought to it first: put in place, read back, compared again
        (observe mode prints the put instead). That happens in the first run whose gold carries the new contract, so no
        hand step races the nightly. Anything else (a changed type, a field the contract dropped) still refuses:
        rebuild with BuildClinicalTrialsV1. Added fields can't be removed in place; reverting such a contract means a
        rebuild too."""
        fields, sha = tm.load_fields()
        require(sha == contract_sha, f"CONTRACT_MISMATCH: repo {sha[:12]} gold {str(contract_sha)[:12]}")
        body = tm.build_mapping(fields, sha)
        settings = self.client.indices.get_settings(index=self.index)[self.index]["settings"]
        sdiff = tm.settings_diff(settings, body["settings"])
        require(not sdiff, f"INDEX_SETTINGS_NOT_CONTRACT: {sdiff}")
        live = self.client.indices.get_mapping(index=self.index)[self.index]["mappings"]
        diff = tm.mapping_diff(live, body["mappings"])
        if diff and upgrade:
            patch, added, refusals = tm.additive_patch(live, body["mappings"])
            require(not refusals, f"INDEX_MAPPING_NOT_CONTRACT: {refusals[:5]}")
            old = (live.get("_meta") or {}).get("contract_sha256", "")
            print(f"{self.index}: contract {old[:12]} -> {sha[:12]}, {len(added)} mapping paths added: {added}")
            if self.cfg["mode"] == "elasticsearch":
                self.client.indices.put_mapping(index=self.index, properties=patch["properties"], meta=patch["_meta"])
                self.counts["mapping_paths_added"] = len(added)
                live = self.client.indices.get_mapping(index=self.index)[self.index]["mappings"]
                diff = tm.mapping_diff(live, body["mappings"])
            else:
                print("observe mode: not put (the elasticsearch run puts it)")
                diff = []
        require(not diff, f"INDEX_MAPPING_NOT_CONTRACT: {diff[:5]}")
        outside = tm.schema_outside_contract(self.sql(f"SELECT * FROM {self.t('api')} LIMIT 0").schema, fields)
        require(not outside, f"GOLD_SCHEMA_OUTSIDE_CONTRACT: {outside[:10]}")
        if self.cfg.get("write_redirects", True):
            ri = self.cfg["redirect_index"]
            props = self.client.indices.get_mapping(index=ri)[ri]["mappings"]["properties"]
            require(all(props.get(k, {}).get("type") == "keyword" for k in ("id", "merge_into_id")), "REDIRECT_MAPPING_NOT_PROVISIONED")

    def stage(self):
        """Decide what to send and prove every delete and redirect is authorized. Writes nothing to search. The document
        is projected from the contract's top-level fields, in contract order (an allowlist: gold's other columns, such
        as content_hash, never reach the index; nested leaves are held to the contract by check_index and the strict
        mapping)."""
        c = self.cfg
        # A field is in gold only once its step has run over every record (contract legend: fills): day-one and build
        # fields always, matching / links / later ones from the night their step joins. Project what gold has; a missing
        # day-one or build field is a broken build.
        fields = tm.load_fields()[0]
        have = set(self.sql(f"SELECT * FROM {self.t('api')} LIMIT 0").columns)
        fills = {e["path"]: e.get("fills") for e in fields["fields"]}
        top = [f for f in tm.top_level_fields(fields) if f != "id"]
        missing = [f for f in top if f not in have and fills.get(f) in ("day-one", "build")]
        require(not missing, f"GOLD_MISSING_FIELDS: {missing[:10]}")
        cols = ", ".join(f"a.`{f}`" for f in top if f in have)
        print("fields not in gold yet (their step hasn't run):", [f for f in top if f not in have])
        docs = self.table("docs", f"""SELECT *, xxhash64(document_json) doc_hash FROM (
            SELECT concat('{ID_PREFIX}', a.id) id, a.updated_date, a.registration_number,
                   to_json(struct(concat('{ID_PREFIX}', a.id) AS id, {cols}), map('ignoreNullFields', 'false')) document_json
            FROM {self.t('api')} a)""")
        exp = self.table("expected", f"SELECT id, updated_date, doc_hash FROM {docs}")
        require(self.count("expected", exp) > 0, "SEARCH_INPUT_EMPTY")
        self.zero("EXPECTED_ID_NULL", f"SELECT * FROM {exp} WHERE id IS NULL OR updated_date IS NULL")
        self.zero("EXPECTED_ID_DUPLICATE", f"SELECT id FROM {exp} GROUP BY id HAVING count(*) > 1")
        if c.get("canary"):
            self.zero("CANARY_IN_DOCUMENTS", f"SELECT id FROM {docs} WHERE instr(lower(document_json), lower('{c['canary']}')) > 0")
        self.zero("EMAIL_IN_DOCUMENTS", f"SELECT id FROM {docs} WHERE {tm.email_in_json_sql('document_json')}")
        self.zero("VALUE_NOT_IN_CONTRACT", tm.values_outside_enums_sql(fields, self.t("api"), have))
        cur = self.table("current_before", f"SELECT id, CAST(updated_date AS TIMESTAMP) updated_date FROM {self.observe(self.index, 'docs')}")
        wm = self.sql(f"""SELECT max(started_at) w FROM {c['runs_table']}
                          WHERE status = 'SUCCEEDED' AND index_name = '{self.index}'""").collect()[0].w
        self.watermark = str(wm) if wm is not None else c["first_watermark"]
        ledger = f"(SELECT id, doc_hash FROM {c['ledger_table']} WHERE index_name = '{self.index}')"
        self.table("upserts", f"""SELECT d.id, d.document_json FROM {docs} d
            LEFT JOIN {cur} s ON s.id = d.id LEFT JOIN {ledger} l ON l.id = d.id
            WHERE s.id IS NULL OR d.updated_date >= CAST('{self.watermark}' AS TIMESTAMP)
               OR NOT (date_trunc('SECOND', s.updated_date) <=> date_trunc('SECOND', d.updated_date))
               OR NOT (l.doc_hash <=> d.doc_hash)""")
        stale = self.table("stale", f"SELECT id FROM {cur} EXCEPT SELECT id FROM {exp}")
        # a doc leaves the index only when gold's entity table says GONE (ClinicalTrials.gov removed it, or a split
        # took it) or REDIRECTED with its alias written
        self.table("stale_dispositions", f"""SELECT s.id, st.status,
              CASE WHEN st.status = 'GONE' THEN 'GONE'
                   WHEN st.status = 'REDIRECTED' AND x.canonical_id IS NOT NULL THEN 'REDIRECTED' ELSE 'UNAUTHORIZED' END disposition
            FROM {stale} s LEFT JOIN {self.t('entities')} st ON s.id = concat('{ID_PREFIX}', st.stable_id)
            LEFT JOIN {self.t('aliases')} x ON s.id = concat('{ID_PREFIX}', x.old_id)""")
        self.zero("PUBLIC_REVERSE_GATE", f"SELECT * FROM {self.w}stale_dispositions WHERE disposition = 'UNAUTHORIZED'")
        n_stale, n_exp = self.count("stale", stale), self.counts["expected"]
        require(n_stale <= float(c.get("delete_fuse", 0.05)) * n_exp, f"DELETE_FUSE: {n_stale} stale of {n_exp}")
        # a redirect to a trial its registry removed (GONE) is not published: there is nothing left to land on
        gone = f"(SELECT stable_id FROM {self.t('entities')} WHERE status = 'GONE')"
        red = self.table("redirects", f"""SELECT concat('{ID_PREFIX}', old_id) id, concat('{ID_PREFIX}', canonical_id) merge_into_id
            FROM {self.t('aliases')} a LEFT ANTI JOIN {gone} g ON g.stable_id = a.canonical_id
            UNION ALL SELECT concat(registry, ':', upper(number)), concat('{ID_PREFIX}', trial_id)
            FROM {self.t('lookup')} l LEFT ANTI JOIN {gone} g ON g.stable_id = l.trial_id
            WHERE kind = 'alias' AND trial_id IS NOT NULL""")
        self.zero("REDIRECT_ID_SHAPE", f"SELECT * FROM {red} WHERE id NOT LIKE '{ID_PREFIX}%' AND NOT id RLIKE r'{REGISTRY_ID}'")
        self.zero("REDIRECT_NULL", f"SELECT * FROM {red} WHERE id IS NULL OR merge_into_id IS NULL")
        self.zero("REDIRECT_DUPLICATE", f"SELECT id FROM {red} GROUP BY id HAVING count(*) > 1")
        self.zero("REDIRECT_TO_SELF", f"SELECT * FROM {red} WHERE id = merge_into_id")
        self.zero("REDIRECT_CHAIN", f"SELECT r.* FROM {red} r JOIN {red} r2 ON r2.id = r.merge_into_id")
        self.zero("REDIRECT_TARGET_NOT_ACTIVE", f"SELECT r.* FROM {red} r LEFT JOIN {exp} e ON e.id = r.merge_into_id WHERE e.id IS NULL")
        self.zero("REDIRECTED_ID_STILL_ACTIVE", f"SELECT r.* FROM {red} r JOIN {exp} e ON e.id = r.id")
        for name in ("current_before", "upserts", "redirects"):
            self.count(name, self.w + name)
        if c.get("write_redirects", True):
            held = f"SELECT id FROM {self.observe(c['redirect_index'], 'redirects')} WHERE id NOT LIKE '{ID_PREFIX}%'"
            n_held = self.sql(f"SELECT count(*) n FROM ({held})").collect()[0].n
            n_gone = self.sql(f"SELECT count(*) n FROM ({held} EXCEPT SELECT id FROM {red})").collect()[0].n
            self.counts["registry_aliases_dropped"] = n_gone
            require(n_gone <= max(50, float(c.get("delete_fuse", 0.05)) * n_held),
                    f"REGISTRY_ALIAS_FUSE: {n_gone} of {n_held} registry-number redirects would go")

    def publish(self, contract_sha):
        """Documents, then redirects (verified exactly), then deletes (verified); then the mapping, the alias and the
        canary trial are checked again, and the ledger records what this index now holds."""
        w, c = self.w, self.cfg
        after = self.w + "current_before"
        if self.counts["upserts"]:
            self.write(f"SELECT id, document_json FROM {w}upserts", self.index, "docs")
            self.refresh(self.index)
            after = self.observe(self.index, "docs")
        self.zero("EXPECTED_DOC_MISSING", f"SELECT id FROM {w}expected EXCEPT SELECT id FROM {after}")
        self.zero("DOC_GENERATION", f"""SELECT e.id FROM {w}expected e JOIN {after} s USING (id)
            WHERE NOT (date_trunc('SECOND', CAST(s.updated_date AS TIMESTAMP)) <=> date_trunc('SECOND', e.updated_date))""")
        if c.get("write_redirects", True):
            ri = c["redirect_index"]
            self.write(f"SELECT id, merge_into_id FROM {w}redirects", ri, "redirects")
            self.refresh(ri)
            red = self.observe(ri, "redirects")
            # an un-merge (an id ACTIVE again) leaves a redirect behind, and so does a number its registry no longer
            # retires for one trial (checked against the fuse in stage) and a target that went GONE: delete exactly those
            unmerged = self.table("redirects_unmerged", f"SELECT id FROM {red} EXCEPT SELECT id FROM {w}redirects")
            if self.count("redirects_unmerged", unmerged):
                self.zero("UNMERGE_NOT_ACTIVE", f"SELECT u.id FROM {unmerged} u LEFT JOIN {w}expected e USING (id) "
                          f"LEFT ANTI JOIN (SELECT concat('{ID_PREFIX}', a.old_id) id FROM {self.t('aliases')} a "
                          f"JOIN {self.t('entities')} s ON s.stable_id = a.canonical_id AND s.status = 'GONE') g ON g.id = u.id "
                          f"WHERE e.id IS NULL AND NOT u.id RLIKE r'{REGISTRY_ID}'")
                self.write(f"SELECT id FROM {unmerged}", ri, "delete", deleting=True)
                self.refresh(ri)
                red = self.observe(ri, "redirects")
            self.zero("REDIRECT_MAPPING_MISMATCH", f"""(SELECT id, merge_into_id FROM {w}redirects EXCEPT SELECT id, merge_into_id FROM {red})
                UNION ALL (SELECT id, merge_into_id FROM {red} EXCEPT SELECT id, merge_into_id FROM {w}redirects)""")
        final = after
        if self.counts["stale"]:
            self.write(f"SELECT id FROM {w}stale", self.index, "delete", deleting=True)
            self.refresh(self.index)
            final = self.observe(self.index, "docs")
        self.zero("DELETIONS_VERIFIED", f"SELECT id FROM {final} INTERSECT SELECT id FROM {w}stale")
        self.zero("EXPECTED_DOCS_VERIFIED", f"""(SELECT id FROM {w}expected EXCEPT SELECT id FROM {final})
            UNION ALL (SELECT id FROM {final} EXCEPT SELECT id FROM {w}expected)""")
        self.check_index(contract_sha)                    # nothing the writes did changed the mapping
        require(self.alias_target() == self.index, "READ_ALIAS_MOVED_DURING_SYNC")
        if c.get("canary"):
            self.check_canary_trial()
        self.spark.table(w + "expected").selectExpr(f"'{self.index}' index_name", "id", "doc_hash") \
            .write.mode("overwrite").option("replaceWhere", f"index_name = '{self.index}'").saveAsTable(c["ledger_table"])
        self.counts["index_docs"] = self.client.count(index=self.index)["count"]

    def check_canary_trial(self):
        """The canary trial (its bronze prose carries the canary) is in the index once, with its facts, and the canary
        is not in its stored document. Skipped, with a note, when gold no longer has that trial."""
        c = self.cfg
        n = self.sql(f"SELECT count(*) n FROM {self.w}docs WHERE registration_number = '{c['canary_nct']}'").collect()[0].n
        if not n:
            print(f"canary trial {c['canary_nct']} is not in gold; its stored-document check is skipped")
            return
        res = self.client.search(index=self.index, query={"term": {"ids.nct.lower": c["canary_nct"].lower()}}, size=2)
        docs = res["hits"]["hits"]
        require(len(docs) == 1, f"CANARY_TRIAL_NOT_ONE_DOC: {len(docs)}")
        require(c["canary"].lower() not in json.dumps(docs[0]["_source"]).lower(), "CANARY_IN_STORED_DOCUMENT")

    def record(self, started_at, status, contract_sha, error=None):
        c = self.cfg
        self.spark.createDataFrame(
            [(str(self.run_id), self.index, c["read_alias"], started_at, status, c["mode"], getattr(self, "watermark", None),
              c.get("gold_run_id"), self.versions.get("api"), self.versions.get("entities"), self.versions.get("aliases"),
              contract_sha, json.dumps(self.counts), (error or "")[:4000])],
            "run_id STRING, index_name STRING, read_alias STRING, started_at TIMESTAMP, status STRING, mode STRING, "
            "watermark STRING, gold_run_id STRING, api_table_version BIGINT, entities_table_version BIGINT, "
            "aliases_table_version BIGINT, contract_sha256 STRING, counts STRING, error STRING",
        ).selectExpr("run_id", "index_name", "read_alias", "started_at", "current_timestamp() finished_at", "status", "mode",
                     "watermark", "gold_run_id", "api_table_version", "entities_table_version", "aliases_table_version",
                     "contract_sha256", "counts", "error").write.mode("append").saveAsTable(c["runs_table"])


def run(spark, dbutils, cfg, run_id, contract_sha):
    """One sync. A run in 'observe' mode is recorded as OBSERVED and never advances the watermark or the ledger."""
    started_at = spark.sql("SELECT current_timestamp() t").collect()[0].t
    s = Sync(spark, dbutils, cfg, run_id)
    try:
        s.check_index(contract_sha, upgrade=True)
        s.stage()
        if cfg["mode"] == "elasticsearch":
            s.publish(contract_sha)
        s.record(started_at, "SUCCEEDED" if cfg["mode"] == "elasticsearch" else "OBSERVED", contract_sha)
    except Exception as e:
        s.record(started_at, "FAILED", contract_sha, f"{type(e).__name__}: {e}")
        raise
    return s.index, s.counts
