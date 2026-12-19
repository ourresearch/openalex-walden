"""Nightly grants runtime: one run row, one lock (with crash takeover), fixed scratch, inputs read once per run.

What the old release wrapper did and this keeps:
  - every input is bound ONCE per run at the version current when the run starts (no multi-day pins, no waiting);
    materialized views (no Delta history) are copied into scratch at start instead
  - the D0 derivations (crossref/datacite record projections, funder map, normalization) are rebuilt from those inputs
  - every write goes through write(), fenced to the configured prefixes
"""
import json
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

from stable_award_ids import compact, ident, literal, sha, short
from capture_support import verify_body
import award_source_rank   # the one rank table: which raw rows are records of a grant (ranks 1-3)

# Which history operations change no rows is written once, in openalex.works.is_maintenance_op (oxjob #1997; this list named
# "COMPUTE STATISTICS", which Databricks never writes, and missed "COMPUTE STATS" and "SET TBLPROPERTIES": oxjob #1875).
MAINTENANCE_SQL = "openalex.works.is_maintenance_op(operation)"
# A DELETE newer than this is treated as the first half of a producer rewrite (the version before it is read); an older one is the
# table's final state. The version before an old DELETE can fall out of time travel (7 days): live funders, 10-09.
DELETE_REWRITE_HOURS = 6
# Delta refuses to read a version older than the table's deleted-file retention (7 days by default). A recent DELETE whose prior
# version is that old is no half rewrite (the table sat untouched for a week before it): its DELETE is the final state. One day of
# margin, since a run reads its bound version for hours (award_topics_v2, 1 Dec: a lone DELETE after a 16 Nov VACUUM).
TIME_TRAVEL_DAYS = 6
PARAM = re.compile(r":(rid|ts)\b")
WRITE_TARGET = re.compile(r"\s*(?:CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|MERGE INTO|UPDATE|INSERT INTO|DELETE FROM)\s+(\S+)", re.I)

# The WorkAwards legs (view, relation key in config["inputs"]) and every other input the build reads.
REQUIRED_INPUTS = {
    "raw", "gtr", "crossref", "datacite", "crossref_grants", "datacite_items", "funders", "awards", "aliases",
    "works", "topics", "keywords", "sdgs", "work_funder", "grobid", "crossref_work_funders", "funder_reported_links",
    "datacite_work_funders", "europepmc_work_funders", "pubmed_work_funders", "relink", "affiliation_lookup",
    "institutions_api", "previous_api", "merged_work_ids_map",
}
DERIVED = {"crossref_records", "datacite_records", "funder_map", "normalization", "normalization_work", "continuity",
           "receipts", "previous_bindings", "last_state", "merge_doi_pairs"}


def raw_source_counts(raw, gtr, col):
    """Rows per source: raw award rows by provenance, and GtR rows (bound to works) as gtr_legacy."""
    return (f"SELECT provenance family,count(*) {col} FROM {raw} GROUP BY 1 "
            f"UNION ALL SELECT 'gtr_legacy',count(*) FROM {gtr} WHERE work_id IS NOT NULL")


CHECK_RUN_WRITES = "openalex_dev."


class Nightly:
    def __init__(self, spark, config, databricks_run_id=None):
        self.spark, self.config = spark, config
        self.run_id = str(uuid.uuid4())
        self.databricks_run_id = str(databricks_run_id) if databricks_run_id else None
        self.started = datetime.now(timezone.utc).replace(microsecond=0)
        self.params = {"rid": self.run_id, "ts": self.started.strftime("%Y-%m-%d %H:%M:%S")}
        self.p = config["registry_prefix"]                    # award_entities, award_keys, run log, lock, carried state
        # A check run (stop_before_apply) builds in its own scratch, so the night's scratch stays the last applied run's:
        # Produce NIH PubMed Relinks and DataCite Work Funders read it (both failed closed 11-01..11-05 after check runs).
        check = bool(config.get("stop_before_apply"))
        self.r = config.get("check_scratch_prefix") if check else config["scratch_prefix"]   # overwritten every run of its kind
        self.require(self.r, "CHECK_SCRATCH_PREFIX_REQUIRED")
        self.require(not check or not (self.r.startswith(config["scratch_prefix"]) or config["scratch_prefix"].startswith(self.r)),
                     "CHECK_RUN_WOULD_WRITE_NIGHTLY_SCRATCH")
        ident(self.p + "award_entities"); ident(self.r + "x")
        self.fence = tuple(config["write_fence"])             # every write target must start with one of these
        self.require(len(self.fence) > 0, "WRITE_FENCE_REQUIRED")
        # Every run gives new grants their permanent ids before any gate, so a check run works on a dev copy of the registry
        # (22 Nov: one on the served registry gave out 91,102 ids, 60,486 of them never published).
        self.require(not check or all(x.startswith(CHECK_RUN_WRITES) for x in (self.p, self.r, *self.fence)), "CHECK_RUN_WRITES_OUTSIDE_DEV")
        self.outputs = {k: ident(v) for k, v in config["outputs"].items()}
        self.require(set(self.outputs) - {"relations", "list_audit"} == {"awards", "aliases", "work_awards", "api"}, "OUTPUT_SET")   # relations: optional (award_relations.py); list_audit: optional (list_legs.py)
        self.versions, self.counts, self.checks, self.log = {}, {}, {}, []
        self.locked = False
        if config.get("require_databricks_run_id"):
            self.require(self.databricks_run_id, "DATABRICKS_RUN_ID_REQUIRED")

    # ---------- primitives ----------
    def require(self, condition, name):
        if not condition:
            raise RuntimeError(name)

    def sql(self, statement, params=None):
        wanted = set(PARAM.findall(statement))
        args = {k: v for k, v in self.params.items() if k in wanted}
        args.update(params or {})
        self.log.append(statement)
        return self.spark.sql(statement, args) if args else self.spark.sql(statement)

    def write(self, statement, params=None):
        match = WRITE_TARGET.match(statement)
        self.require(match is not None, "UNSUPPORTED_WRITE")
        target = ident(match.group(1))
        self.require(target.startswith(self.fence), "WRITE_OUTSIDE_FENCE: " + target)
        if self.locked:
            self.guard()
        return self.sql(statement, params)

    def artifact(self, name, query, params=None):
        relation = ident(self.r + short(name))
        self.write(f"CREATE OR REPLACE TABLE {relation} USING DELTA "
                   f"TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported') AS {query}", params)
        return relation

    def zero(self, name, query):
        rows = self.sql(f"SELECT * FROM ({query}) check_rows LIMIT 20").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + ": " + repr(rows)[:3000])

    def count(self, name, relation):
        n = int(self.sql(f"SELECT count(*) n FROM {relation}").collect()[0].n)
        self.counts[name] = n
        return n

    def graph(self, source, label, idcol="stable_id", nextcol="redirect_to", statuscol="status"):
        """Pointer traversal to a terminal ACTIVE/GONE node; cycles, missing targets and depth > 100 fail (orig stable_award_ids.py:479)."""
        base = self.artifact(label + "_paths_0", f"SELECT {idcol} owner_id,{idcol} stable_id,{nextcol} next_id,{statuscol} status,array({idcol}) path FROM {source}")
        for depth in range(101):
            if not self.sql(f"SELECT 1 FROM {base} WHERE status='REDIRECTED' LIMIT 1").collect():
                break
            self.require(depth < 100, "GRAPH_DEPTH_FUSE")
            self.zero(label + "_cycle_missing", f"SELECT p.owner_id FROM {base} p LEFT JOIN {source} e ON e.{idcol}=p.next_id WHERE p.status='REDIRECTED' AND (e.{idcol} IS NULL OR array_contains(p.path,p.next_id))")
            base = self.artifact(label + f"_paths_{depth+1}", f"SELECT p.owner_id, CASE WHEN p.status='REDIRECTED' THEN e.{idcol} ELSE p.stable_id END stable_id, CASE WHEN p.status='REDIRECTED' THEN e.{nextcol} ELSE p.next_id END next_id, CASE WHEN p.status='REDIRECTED' THEN e.{statuscol} ELSE p.status END status, CASE WHEN p.status='REDIRECTED' THEN concat(p.path,array(e.{idcol})) ELSE p.path END path FROM {base} p LEFT JOIN {source} e ON p.status='REDIRECTED' AND e.{idcol}=p.next_id")
        result = self.artifact(label, f"SELECT owner_id,stable_id,status FROM {base}")
        self.zero(label + "_unique", f"SELECT owner_id FROM {result} GROUP BY owner_id HAVING COUNT(*)<>1")
        self.zero(label + "_shape", f"SELECT * FROM {base} WHERE status NOT IN ('ACTIVE','GONE') OR next_id IS NOT NULL")
        return result

    # ---------- run row + lock ----------
    def start(self):
        p = self.p
        self.write(f"INSERT INTO {p}award_nightly_runs (run_id,databricks_run_id,started_at,status) VALUES (:rid,:dbr,CAST(:ts AS TIMESTAMP),'RUNNING')",
                   {"dbr": self.databricks_run_id})
        rows = self.sql(f"SELECT holder,databricks_run_id FROM {p}award_nightly_lock WHERE lock_name='nightly'").collect()
        self.require(len(rows) == 1, "LOCK_ROW_MISSING")
        holder = rows[0].holder
        if holder is not None:
            self.require(self.holder_is_dead(holder, rows[0].databricks_run_id), "NIGHTLY_LOCK_HELD_BY_LIVE_RUN: " + str(holder))
            self.write(f"UPDATE {p}award_nightly_runs SET status='ABANDONED',finished_at=current_timestamp(),error=concat('lock taken over by ',:rid) WHERE run_id=:old AND status='RUNNING'",
                       {"old": holder})
        # compare-and-set: only one concurrent writer's UPDATE can match the old holder
        self.write(f"UPDATE {p}award_nightly_lock SET holder=:rid,databricks_run_id=:dbr,acquired_at=current_timestamp() WHERE lock_name='nightly' AND holder <=> :old",
                   {"dbr": self.databricks_run_id, "old": holder})
        self.locked = True
        self.guard()
        legacy = self.config.get("legacy_lock")              # old chain / MergeFunders lock: held by this run for its whole life (Codex r1/r2 #3)
        if legacy:
            rows = self.sql(f"SELECT holder FROM {ident(legacy)} WHERE lock_name='registry'").collect()
            self.require(len(rows) == 1, "LEGACY_LOCK_ROW_MISSING")
            old = rows[0].holder
            if old is not None:
                mine = self.sql(f"SELECT status FROM {p}award_nightly_runs WHERE run_id=:old", {"old": old}).collect()
                self.require(mine and mine[0].status != "RUNNING", "LEGACY_REGISTRY_LOCK_HELD: " + str(old))
            self.write(f"UPDATE {ident(legacy)} SET holder=:rid,acquired_at=current_timestamp() WHERE lock_name='registry' AND holder <=> :old", {"old": old})
            got = self.sql(f"SELECT holder FROM {ident(legacy)} WHERE lock_name='registry'").collect()
            self.require(got[0].holder == self.run_id, "LEGACY_REGISTRY_LOCK_CONTENTION")
            self.legacy_locked = True

    def holder_is_dead(self, holder, databricks_run_id):
        """A holder is dead when its run row is finished, or its Databricks run is no longer running."""
        row = self.sql(f"SELECT status FROM {self.p}award_nightly_runs WHERE run_id=:old", {"old": holder}).collect()
        if not row or row[0].status != "RUNNING":
            return True
        if not databricks_run_id:
            return False                                      # a manual holder with no run id is never taken over
        from databricks.sdk import WorkspaceClient
        state = WorkspaceClient().jobs.get_run(int(databricks_run_id)).state
        return state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")

    def guard(self):
        rows = self.sql(f"SELECT holder FROM {self.p}award_nightly_lock WHERE lock_name='nightly'").collect()
        self.require(len(rows) == 1 and rows[0].holder == self.run_id, "NIGHTLY_LOCK_LOST")

    def finish(self, status, error=None):
        details = compact(dict(versions=self.versions, counts=self.counts, checks=self.checks))
        try:
            self.sql(f"UPDATE {self.p}award_nightly_runs SET finished_at=current_timestamp(),status=:status,details_json=:details,error=:error WHERE run_id=:rid",
                     {"status": status, "details": details, "error": error})
        finally:
            if getattr(self, "legacy_locked", False):
                self.require(self.config['legacy_lock'].startswith(self.fence), "WRITE_OUTSIDE_FENCE: legacy lock")
                self.sql(f"UPDATE {ident(self.config['legacy_lock'])} SET holder=NULL,acquired_at=NULL WHERE lock_name='registry' AND holder=:rid")
                self.legacy_locked = False
            if self.locked:
                self.sql(f"UPDATE {self.p}award_nightly_lock SET holder=NULL,databricks_run_id=NULL,acquired_at=NULL WHERE lock_name='nightly' AND holder=:rid")
                self.locked = False

    # ---------- inputs ----------
    @staticmethod
    def bound_version(history):
        """From DESCRIBE HISTORY rows, newest first: (the version to read, (note, delete version) or None). No version means a recent
        DELETE with no prior version in the history: the caller stops."""
        row = history[0]
        for h in history:                                 # newest data commit decides; maintenance after it preserves content
            if h.maintenance:
                continue
            if h.operation == "DELETE" and not h.recent:  # an old lone DELETE is the table's final state, not a half rewrite: read it
                return row, ("_trailing_delete_bound", int(h.version))
            if h.operation == "DELETE":                   # producers rewrite as DELETE then WRITE: never read between the two
                prior = [x for x in history if int(x.version) == int(h.version) - 1]
                if not prior:
                    return None, ("INPUT_ENDS_IN_DELETE_WITHOUT_PRIOR_VERSION", int(h.version))
                if prior[0].past_time_travel:             # ... unless the version before it can't be read: then it's a lone DELETE
                    return row, ("_recent_delete_bound_prior_past_time_travel", int(h.version))
                return prior[0], ("_skipped_trailing_delete", int(h.version))
            return row, None
        return row, None

    def bind(self, view, relation):
        """Current version, read once: every later statement reads exactly this version (no drift inside a run)."""
        relation = ident(relation)
        try:
            history = self.sql(f"""SELECT version,timestamp,operation,{MAINTENANCE_SQL} maintenance,
                timestamp >= current_timestamp() - INTERVAL {DELETE_REWRITE_HOURS} HOURS recent,
                timestamp < current_timestamp() - INTERVAL {TIME_TRAVEL_DAYS} DAYS past_time_travel
              FROM (DESCRIBE HISTORY {relation}) ORDER BY version DESC LIMIT 50""").collect()
        except Exception as exc:
            if "EXPECT_TABLE_NOT_VIEW" not in str(exc) and "not a Delta table" not in str(exc):
                raise
            history = None
        row = None
        if history:
            row, note = self.bound_version(history)
            if note:
                self.require(row is not None, note[0] + ": " + relation)
                self.versions.setdefault(note[0], []).append(dict(relation=relation, delete_version=note[1]))
        if history is None:                                   # a view / materialized view: copy it now
            copy = self.artifact("in_" + view, f"SELECT * FROM {relation}")
            self.versions[view] = dict(relation=relation, copied_to=copy, rows=self.count("input_" + view, copy))
            self.sql(f"SELECT * FROM {copy}").createOrReplaceTempView(view + "_v")
            return
        self.versions[view] = dict(relation=relation, version=int(row.version), timestamp=str(row.timestamp), operation=row.operation)
        self.sql(f"SELECT * FROM {relation} VERSION AS OF {int(row.version)}").createOrReplaceTempView(view + "_v")

    def bind_inputs(self):
        inputs = self.config["inputs"]
        self.require(set(inputs) == REQUIRED_INPUTS, "INPUT_SET: " + compact(sorted(set(inputs) ^ REQUIRED_INPUTS)))
        for view, relation in inputs.items():
            self.bind(view, relation)
        import list_legs                                      # pinned ADD / SUPPRESS lists (config "list_legs"); before derive: feeds a leg
        list_legs.bind(self)
        import org_id_rors                                    # pinned RNSR lab code -> ROR (config "org_id_rors"), oxjob #123.5
        org_id_rors.bind(self)
        self.derive_inputs()

    def identity_file(self, name):
        return (Path(self.config["package_root"]) / "identity" / name).read_text()

    def verify_udfs(self):
        for fn, file in (("openalex.awards.award_norm_key", "udf_award_norm_key.body.sql"),
                         ("openalex.awards.award_id_is_weak", "udf_award_id_is_weak.body.sql")):
            verify_body(self.sql("DESCRIBE FUNCTION EXTENDED " + fn).collect(), sha(self.identity_file(file)))   # LIVE_UDF_BODY_CHANGED

    def derive_inputs(self):
        """Port of NightlyD0 01-06 + CaptureD0 normalization_work/continuity (deployed nightly/sql, CaptureD0.r1.py:170-200)."""
        r, p = self.r, self.p
        self.verify_udfs()
        sharp = ",".join(str(int(x)) for x in json.loads(self.identity_file("sharp_funders.json"))["sharp_funders"])
        if self.config.get("live_funders"):
            self.add_new_funders()
        import award_curations                                # oxjob #3033: grant curations' inputs; curated grant rows join raw_v
        award_curations.bind(self)                            # (config "curations"; without it nothing is bound or joined)
        self.view("crossref_records", self.artifact("crossref_records", "SELECT DOI record_doi,URL record_url,type record_type FROM crossref_grants_v"))
        self.view("datacite_records", self.artifact("datacite_records", "SELECT id record_id,attributes.types.resourceTypeGeneral resource_type FROM datacite_items_v"))
        self.view("funder_map", self.artifact("funder_map", """WITH RECURSIVE p(source_funder_id,current_id,next_id,depth) AS (
            SELECT funder_id,funder_id,merge_into_id,0 FROM funders_v
            UNION ALL SELECT p.source_funder_id,f.funder_id,f.merge_into_id,p.depth+1 FROM p JOIN funders_v f ON f.funder_id=p.next_id
            WHERE p.next_id IS NOT NULL AND p.depth<20)
          SELECT source_funder_id,current_id canonical_funder_id,depth FROM p WHERE next_id IS NULL LIMIT ALL"""))
        self.view("normalization", self.artifact("normalization", f"""WITH obs AS (
            SELECT id staging_id,funder_id,lower(funder_award_id) award_key,funder_award_id award_raw,
              {award_source_rank.is_direct_sql('x')} direct,true from_raw,false from_gtr FROM raw_v x
            UNION ALL SELECT ABS(XXHASH64(id)) % 9000000000,funder_id,lower(funder_award_id),funder_award_id,true,false,true FROM gtr_v),
          t AS (SELECT staging_id,funder_id,award_key,bool_or(direct) is_direct,min(award_raw) award_sample,count(*) n_obs,
              bool_or(from_raw) has_raw,bool_or(from_gtr) has_gtr FROM obs GROUP BY staging_id,funder_id,award_key),
          c AS (SELECT t.*,COALESCE(m.canonical_funder_id,t.funder_id) canonical_funder_id,CASE WHEN t.is_direct THEN 'registry' ELSE 'deposited' END regime
              FROM t LEFT JOIN {r}funder_map m ON m.source_funder_id=t.funder_id),
          w AS (SELECT c.*,CASE WHEN c.is_direct THEN false ELSE COALESCE(openalex.awards.award_id_is_weak(c.canonical_funder_id,c.award_sample),false) END is_weak,
              c.canonical_funder_id IN ({sharp}) sharp_eligible FROM c)
          SELECT staging_id,funder_id,award_key,is_direct,CASE WHEN sharp_eligible AND NOT is_weak
            THEN openalex.awards.award_norm_key(canonical_funder_id,award_sample,regime) END sharp_key,
            sharp_eligible,is_weak,canonical_funder_id,regime,award_sample,n_obs,has_raw,has_gtr FROM w"""))
        self.d0_checks()
        from work_awards import leg_sql
        self.view("work_observations_in", self.artifact("work_observations_in", f"SELECT DISTINCT * FROM ({leg_sql()})"))
        self.view("normalization_work", self.artifact("normalization_work", f"""WITH inputs AS (
            SELECT DISTINCT f.canonical_funder_id funder_id,w.award_key,w.is_direct FROM work_observations_in_v w LEFT JOIN funder_map_v f ON f.source_funder_id=w.source_funder_id
            UNION SELECT f.canonical_funder_id,lower(a.old_funder_award_id),false FROM aliases_v a LEFT JOIN funder_map_v f ON f.source_funder_id=a.funder_id),
          seeded AS (SELECT DISTINCT canonical_funder_id funder_id,award_key,is_direct FROM normalization_v),
          gaps AS (SELECT i.* FROM inputs i LEFT ANTI JOIN seeded s ON s.funder_id <=> i.funder_id AND s.award_key <=> i.award_key AND s.is_direct=i.is_direct),
          flags AS (SELECT *,funder_id IN ({sharp}) sharp_eligible,
            CASE WHEN is_direct THEN false ELSE coalesce(openalex.awards.award_id_is_weak(funder_id,award_key),false) END is_weak FROM gaps)
          SELECT funder_id,award_key,is_direct,CASE WHEN sharp_eligible AND NOT is_weak THEN
            openalex.awards.award_norm_key(funder_id,award_key,CASE WHEN is_direct THEN 'registry' ELSE 'deposited' END) END sharp_key,
            sharp_eligible,is_weak FROM flags"""))
        self.verify_udfs()                                    # a definition change during materialization also fails
        self.zero("WORK_FUNDER_MAP_COVERAGE", "SELECT w.* FROM work_observations_in_v w LEFT ANTI JOIN funder_map_v f ON f.source_funder_id=w.source_funder_id WHERE w.source_funder_id IS NOT NULL")
        self.zero("ALIAS_FUNDER_MAP_COVERAGE", "SELECT a.* FROM aliases_v a LEFT ANTI JOIN funder_map_v f ON f.source_funder_id=a.funder_id WHERE a.funder_id IS NOT NULL")
        self.zero("NORMALIZATION_WORK_UNIQUE", "SELECT funder_id,award_key,is_direct FROM normalization_work_v GROUP BY ALL HAVING count(*)<>1")
        self.zero("NORMALIZATION_UNION_UNIQUE", """SELECT funder_id,award_key,is_direct FROM (
            SELECT DISTINCT canonical_funder_id funder_id,award_key,is_direct,sharp_key,sharp_eligible,is_weak FROM normalization_v
            UNION SELECT * FROM normalization_work_v) GROUP BY ALL HAVING count(*)<>1""")
        self.spark.sql("""SELECT CAST(NULL AS STRING) old_observation_key,CAST(NULL AS STRING) new_observation_key,
            CAST(NULL AS BIGINT) stable_id,CAST(NULL AS BIGINT) old_funder_id,CAST(NULL AS BIGINT) new_funder_id,
            CAST(NULL AS STRING) namespace,CAST(NULL AS STRING) source_record_id,CAST(NULL AS STRING) producer_code_sha,
            CAST(NULL AS STRING) evidence_uri WHERE false""").createOrReplaceTempView("continuity_v")   # empty: unproven corrections block
        # carried state (written by the previous successful run)
        for view, table in (("previous_bindings", "award_bindings_last"), ("merge_doi_pairs", "award_merge_doi_pairs")):
            self.bind(view, p + table)
        # withdrawal evidence is per SOURCE (raw provenance, or the adapter family): the deployed SQL joins on `family`
        self.sql("SELECT observation_key,stable_id,source family FROM previous_bindings_v").createOrReplaceTempView("previous_bindings")
        self.bind("state_transitions", p + "award_state_transitions")
        # optional approved inputs, e.g. {"migration_manifest": "<relation>"} for an approved duplicate-retirement batch;
        # "affiliation_answers" = the affiliation matcher's answers, read before the legacy lookup (create_api.py);
        # "award_recipients_raw" (award_recipients.py), "exchange_rates" / "exchange_rates_annual" (award_usd.py): oxjob #1570;
        # "investigator_authors" + "investigator_profiles" (award_investigators.py): the author on each investigator, oxjob #1847
        # "source_owners" (provenance, funder_id): the own-funder rule of award_source_rank.py (a loader row for another funder is rank 3)
        # "link_curations" (list_legs.py): a person's add / remove of a grant-paper link, oxjob #2144
        # "created_date_restore" (id, created_date; build_awards.keep_created_date): grant dates served before the 2026 churn
        # "feed_twins" (rule, loser_number, target_number): a grant on two of a funder's lists (feed_twin.py), oxjob #3301
        # "award_id_allowlist" (funder_award_id; grant_doi.keep_number): numbers rule 2 never drops, as is_usable_award_id (oxjob #2373)
        # "grant_doi_mentions" (work_id, doi, held; grant_doi.cited_rows): the DOIs of our grants that papers' texts cite, oxjob #3124
        # "proposal_links" (award_proposals.matcher_sql): the daily proposal matcher's answers (lib/proposal_links.py), oxjob #2933
        for view, relation in self.config.get("extra_inputs", {}).items():
            self.require(view in ("migration_manifest", "award_relations_raw", "award_recipients_raw", "award_classifications_raw",
                                  "exchange_rates", "exchange_rates_annual", "funding_flows_baseline", "affiliation_answers",
                                  "investigator_authors", "investigator_profiles", "source_owners", "link_curations",
                                  "created_date_restore", "grant_doi_mentions", "award_id_allowlist", "feed_twins",
                                  "proposal_links"),
                         "UNKNOWN_EXTRA_INPUT: " + view)
            self.bind(view, relation)
        # yesterday's public state: ids in the live awards table are ACTIVE; everything else as the registry says
        self.sql(f"""SELECT e.stable_id,CASE WHEN a.id IS NOT NULL THEN 'ACTIVE' WHEN e.status='ACTIVE' THEN 'UNPUBLISHED' ELSE e.status END status,e.redirect_to
            FROM {p}award_entities e LEFT JOIN (SELECT DISTINCT id FROM awards_v) a ON a.id=e.stable_id""").createOrReplaceTempView("last_state")
        self.zero("PUBLIC_ID_IN_REGISTRY", f"SELECT a.id FROM awards_v a LEFT ANTI JOIN {p}award_entities e ON e.stable_id=a.id")

    def add_new_funders(self):
        """Funders created in the live table after the basis snapshot are added to this run's funder view, if unmerged.
        A new funder id cannot own, redirect or re-canonicalise any existing grant (nothing in the basis points to it), so
        this can't move an existing id; it only stops a new funder's first grants/links from failing MISSING_FUNDER.
        Merges, deletes and edits of existing funders still reach grants only through the reviewed basis refresh."""
        self.bind("live_funders", self.config["live_funders"])
        v = self.versions["funders"]
        basis = f"{v['relation']} VERSION AS OF {v['version']}" if "version" in v else v["copied_to"]
        cols = [f.name for f in self.spark.table("funders_v").schema.fields]
        live_cols = {f.name for f in self.spark.table("live_funders_v").schema.fields}
        self.require({"funder_id", "merge_into_id"} <= live_cols, "LIVE_FUNDERS_SCHEMA")
        pick = ",".join(f"l.{c}" if c in live_cols else f"NULL AS {c}" for c in cols)
        added = self.artifact("funder_additions", f"""SELECT {pick} FROM live_funders_v l LEFT ANTI JOIN {basis} b ON b.funder_id=l.funder_id
            WHERE l.merge_into_id IS NULL""")
        self.counts["funders_auto_added"] = self.count("funder_additions", added)
        self.sql(f"SELECT * FROM {basis} UNION ALL SELECT * FROM {added}").createOrReplaceTempView("funders_v")
        n = self.sql(f"""SELECT count(*) n FROM {basis} b FULL JOIN live_funders_v l ON l.funder_id=b.funder_id
            WHERE (b.funder_id IS NOT NULL AND l.funder_id IS NOT NULL AND NOT(b.merge_into_id <=> l.merge_into_id))
               OR (b.funder_id IS NULL AND l.merge_into_id IS NOT NULL)""").collect()[0].n
        self.counts["funder_merges_pending_basis_update"] = int(n)    # merges not yet reviewed into the basis

    def has_extra(self, name):
        return name in self.config.get("extra_inputs", {})

    def view(self, name, relation):
        self.sql(f"SELECT * FROM {relation}").createOrReplaceTempView(name + "_v")

    def d0_checks(self):
        """The identity-relevant D0 gates (deployed nightly/sql/08_gates_registry.sql); info rows and pin checks dropped."""
        r = self.r
        z = self.zero
        z("FUNDER_MAP_ROWS", f"SELECT 1 WHERE (SELECT count(*) FROM {r}funder_map)<>(SELECT count(*) FROM funders_v)")
        z("FUNDER_MAP_UNIQUE", f"SELECT source_funder_id FROM {r}funder_map GROUP BY 1 HAVING count(*)<>1")
        z("FUNDER_MAP_CANONICAL_NOT_NULL", f"SELECT * FROM {r}funder_map WHERE canonical_funder_id IS NULL")
        z("FUNDER_MAP_TERMINAL", f"SELECT m.* FROM {r}funder_map m JOIN funders_v f ON f.funder_id=m.canonical_funder_id WHERE f.merge_into_id IS NOT NULL")
        z("FUNDER_MAP_COVERS_SOURCES", f"SELECT n.funder_id FROM (SELECT DISTINCT funder_id FROM {r}normalization WHERE funder_id IS NOT NULL) n LEFT ANTI JOIN {r}funder_map m ON m.source_funder_id=n.funder_id")
        z("NORMALIZATION_UNIQUE_TRIPLE", f"SELECT staging_id,funder_id,award_key FROM {r}normalization GROUP BY ALL HAVING count(*)<>1")
        z("NORMALIZATION_COVERS_RAW", f"SELECT DISTINCT id,funder_id,lower(funder_award_id) FROM raw_v x LEFT ANTI JOIN {r}normalization n ON n.staging_id=x.id AND n.funder_id <=> x.funder_id AND n.award_key <=> lower(x.funder_award_id)")
        z("NORMALIZATION_COVERS_GTR", f"SELECT DISTINCT id FROM gtr_v g LEFT ANTI JOIN {r}normalization n ON n.staging_id=ABS(XXHASH64(g.id)) % 9000000000 AND n.funder_id <=> g.funder_id AND n.award_key <=> lower(g.funder_award_id)")
        z("DIRECT_NEVER_WEAK", f"SELECT * FROM {r}normalization WHERE is_direct AND is_weak")
        z("WEAK_NOT_NULL", f"SELECT * FROM {r}normalization WHERE is_weak IS NULL")
        z("SHARP_ONLY_ELIGIBLE", f"SELECT * FROM {r}normalization WHERE sharp_key IS NOT NULL AND NOT (sharp_eligible AND NOT is_weak)")
        z("CROSSREF_RECORDS_GRANT", f"SELECT * FROM {r}crossref_records WHERE record_type<>'grant' OR record_type IS NULL")
        z("CROSSREF_RECORDS_DOI_DISTINCT", f"SELECT lower(record_doi) FROM {r}crossref_records GROUP BY 1 HAVING count(*)<>1")
        z("DATACITE_RECORDS_AWARD", f"SELECT * FROM {r}datacite_records WHERE resource_type<>'Award' OR resource_type IS NULL")
        z("DATACITE_RECORDS_ID_DISTINCT", f"SELECT lower(record_id) FROM {r}datacite_records GROUP BY 1 HAVING count(*)<>1")
        z("CROSSREF_DOI_IN_RECORDS", f"SELECT c.* FROM crossref_v c LEFT ANTI JOIN {r}crossref_records x ON lower(trim(c.doi))=lower(trim(x.record_url)) WHERE c.doi IS NOT NULL")
        z("DATACITE_DOI_IN_RECORDS", f"SELECT d.* FROM datacite_v d LEFT ANTI JOIN {r}datacite_records x ON lower(trim(d.doi))=concat('https://doi.org/',lower(trim(x.record_id))) WHERE d.doi IS NOT NULL")

    def family_receipts(self):
        """Per-source completeness (replaces CaptureD0's hard-coded receipts, CaptureD0.r1.py:219). Counted on each source's RAW
        rows (raw award rows by provenance; GtR rows as gtr_legacy), not on deduplicated observations: sources share observation
        keys and the newest row wins, so an observation count swings between sources whenever one job rewrites its rows
        (10-01: DataCite 126,394 -> ~68k with nothing lost). A source is complete when today's rows are >= family_min_ratio of the
        rows the last successful run read, measured on that run's own raw/GtR versions. Before the first successful run there is
        no baseline and the ratio is skipped (recorded in `_source_baseline`). When a successful run exists but its versions can't
        be read (not recorded, or past the 7-day retention), the night STOPS (SOURCE_BASELINE_UNREADABLE) unless the run is
        given "allow_missing_source_baseline": true (overrides_json, one night). The effective ratios go into counts."""
        r, ratio = self.r, float(self.config.get("family_min_ratio", 0.98))
        overrides = self.config.get("source_min_ratio_overrides", {})
        floor = " ".join(f"WHEN {literal(k)} THEN {float(v)}" for k, v in overrides.items())
        ratio_sql = f"CASE family {floor} ELSE {ratio} END" if overrides else str(ratio)
        prev = self.baseline_sql()
        allow = bool(self.config.get("allow_missing_source_baseline", False))
        self.counts["_source_ratio"] = dict(default=ratio, overrides={k: float(v) for k, v in overrides.items()},
                                            allow_missing_source_baseline=allow)
        if prev is None and self.counts["_source_baseline"] != "none: no successful run yet":
            self.require(allow, "SOURCE_BASELINE_UNREADABLE: " + self.counts["_source_baseline"])
        prev_sql = prev or "(SELECT CAST(NULL AS STRING) family,CAST(NULL AS BIGINT) prev_n WHERE false)"
        complete = f"coalesce(cur_n,0)>={ratio_sql}*coalesce(prev_n,0)" if prev else "true"
        # with grant curations on (award_curations.enabled, oxjob #3033) the curated grant sources always have a receipt, with 0 rows
        # on a night without any: a grant one of them served last night is then withdrawn (GONE) when its rows go, never left
        # RENUMBER. Off, the receipts are main's.
        import award_curations
        if award_curations.enabled(self):
            zero = "".join(f" UNION ALL SELECT '{f}',0" for f in award_curations.FAMILIES)
            cur = f"SELECT family,sum(cur_n) cur_n FROM (\n              {raw_source_counts('raw_v', 'gtr_v', 'cur_n')}{zero}) u GROUP BY family"
        else:
            cur = raw_source_counts('raw_v', 'gtr_v', 'cur_n')
        self.view("receipts", self.artifact("receipts", f"""WITH cur AS ({cur}),
            prev AS (SELECT family,prev_n FROM {prev_sql})
          SELECT family,coalesce(cur_n,0) observations,coalesce(prev_n,0) previous_observations,
            true success,true parser_ok,{complete} coverage_complete FROM prev FULL JOIN cur USING(family)"""))
        for row in self.sql(f"SELECT * FROM {r}receipts").collect():
            self.counts["source_" + str(row.family)] = int(row.observations)
            if not row.coverage_complete:
                self.counts.setdefault("_sources_below_ratio", []).append(dict(source=row.family, now=int(row.observations), before=int(row.previous_observations)))

    def baseline_sql(self):
        """Raw/GtR row counts per source at the versions the last successful run read; None if unavailable."""
        rows = self.sql(f"""SELECT details_json FROM {self.p}award_nightly_runs WHERE status LIKE 'SUCCEEDED%' AND details_json IS NOT NULL
            ORDER BY started_at DESC LIMIT 1""").collect()
        if not rows:
            self.counts["_source_baseline"] = "none: no successful run yet"
            return None
        v = json.loads(rows[0].details_json).get("versions", {})
        raw, gtr = v.get("raw") or {}, v.get("gtr") or {}
        if "version" not in raw or "version" not in gtr:
            self.counts["_source_baseline"] = "none: last run did not record raw/gtr versions"
            return None
        sql = f"({raw_source_counts(ident(raw['relation']) + ' VERSION AS OF ' + str(int(raw['version'])), ident(gtr['relation']) + ' VERSION AS OF ' + str(int(gtr['version'])), 'prev_n')})"
        try:
            self.sql(f"SELECT count(*) FROM {sql} b").collect()
        except Exception as exc:                          # e.g. versions past the 7-day retention
            self.counts["_source_baseline"] = "unavailable: " + str(exc)[:200]
            return None
        self.counts["_source_baseline"] = f"raw v{raw['version']}, gtr v{gtr['version']}"
        return sql

    # ---------- publish ----------
    def swap(self, mapping):
        """Each CREATE OR REPLACE is one atomic Delta commit; every gate precedes the first one."""
        self.require(self.checks and all(self.checks.values()), "CHECKS_NOT_PASSED")
        for destination, candidate in mapping.items():
            self.write(f"CREATE OR REPLACE TABLE {ident(destination)} USING DELTA TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported') AS SELECT * FROM {ident(candidate)}")
