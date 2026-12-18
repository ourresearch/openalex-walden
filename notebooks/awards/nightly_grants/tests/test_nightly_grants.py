"""Offline tests: runtime guards, step order, search writer/publish order, and port drift (no warehouse, no network)."""
import ast
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
BUILD = ROOT.parent
sys.path.insert(0, str(ROOT / "lib"))

import nightly_runtime
import sync_awards
from nightly_runtime import Nightly


# ---------- fakes ----------
class Result:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def collect(self):
        return self.rows

    def take(self, n):
        return self.rows[:n]

    def createOrReplaceTempView(self, name):
        pass


class FakeSpark:
    """Records statements; answers lock/run-row reads from a tiny in-memory state."""
    def __init__(self, holder=None, holder_status=None, holder_dbr=None, counts=None):
        self.statements, self.holder, self.holder_status, self.holder_dbr = [], holder, holder_status, holder_dbr
        self.counts = counts or {}   # c.count(...) answers: relation -> n (0 when not listed)

    def sql(self, statement, args=None):
        self.statements.append((statement, dict(args or {})))
        s = " ".join(statement.split())
        if s.startswith("SELECT count(*) n FROM ") and " " not in s[len("SELECT count(*) n FROM "):]:
            return Result([types.SimpleNamespace(n=self.counts.get(s[len("SELECT count(*) n FROM "):], 0))])
        if s.startswith("SELECT holder,databricks_run_id FROM"):
            return Result([types.SimpleNamespace(holder=self.holder, databricks_run_id=self.holder_dbr)])
        if s.startswith("SELECT status FROM") and "award_nightly_runs" in s:
            return Result([types.SimpleNamespace(status=self.holder_status)] if self.holder_status else [])
        if s.startswith("UPDATE") and "award_nightly_lock SET holder=:rid" in s:
            if (self.holder == args.get("old")):
                self.holder = args["rid"]
            return Result()
        if s.startswith("SELECT holder FROM"):
            return Result([types.SimpleNamespace(holder=self.holder)])
        return Result()


def config(**extra):
    cfg = dict(registry_prefix="dev.lab.ngr_", scratch_prefix="dev.lab.ngr_s_", write_fence=["dev.lab.ngr_"],
               outputs=dict(awards="dev.lab.ngr_out_awards", aliases="dev.lab.ngr_out_aliases",
                            work_awards="dev.lab.ngr_out_work_awards", api="dev.lab.ngr_out_api"),
               inputs={}, sync=dict(mode="none"))
    cfg.update(extra)
    return cfg


# ---------- runtime ----------
def test_write_outside_fence_is_refused():
    c = Nightly(FakeSpark(), config())
    with pytest.raises(RuntimeError, match="WRITE_OUTSIDE_FENCE"):
        c.write("CREATE OR REPLACE TABLE openalex.awards.openalex_awards AS SELECT 1")
    with pytest.raises(RuntimeError, match="UNSUPPORTED_WRITE"):
        c.write("DROP TABLE dev.lab.ngr_x")


def test_only_referenced_parameters_are_sent():
    spark = FakeSpark()
    c = Nightly(spark, config())
    c.sql("SELECT :rid x, 'https://openalex.org' y")
    c.sql("SELECT 1")
    assert spark.statements[0][1] == {"rid": c.run_id}
    assert spark.statements[1][1] == {}


def test_lock_free_is_taken():
    spark = FakeSpark(holder=None)
    c = Nightly(spark, config())
    c.start()
    assert spark.holder == c.run_id and c.locked


def test_lock_held_by_finished_run_is_taken_over_and_marked():
    spark = FakeSpark(holder="old-run", holder_status="FAILED")
    c = Nightly(spark, config())
    c.start()
    assert spark.holder == c.run_id
    assert any("SET status='ABANDONED'" in s for s, _ in spark.statements)


def test_lock_held_by_running_manual_holder_is_refused():
    spark = FakeSpark(holder="manual", holder_status="RUNNING", holder_dbr=None)
    c = Nightly(spark, config())
    with pytest.raises(RuntimeError, match="NIGHTLY_LOCK_HELD_BY_LIVE_RUN"):
        c.start()


def test_swap_requires_every_check_passed():
    c = Nightly(FakeSpark(), config())
    with pytest.raises(RuntimeError, match="CHECKS_NOT_PASSED"):
        c.swap({"dev.lab.ngr_out_awards": "dev.lab.ngr_s_awards_candidate"})
    c.checks = {"A": True, "B": False}
    with pytest.raises(RuntimeError, match="CHECKS_NOT_PASSED"):
        c.swap({"dev.lab.ngr_out_awards": "dev.lab.ngr_s_awards_candidate"})


def test_failed_zero_check_raises_and_records():
    class One(FakeSpark):
        def sql(self, statement, args=None):
            return Result([types.SimpleNamespace(x=1)])
    c = Nightly(One(), config())
    with pytest.raises(RuntimeError, match="SOME_GATE"):
        c.zero("SOME_GATE", "SELECT 1")
    assert c.checks["SOME_GATE"] is False


def test_input_set_is_exact():
    c = Nightly(FakeSpark(), config(inputs={"raw": "a.b.c"}))
    with pytest.raises(RuntimeError, match="INPUT_SET"):
        c.bind_inputs()


def test_check_run_builds_in_its_own_scratch():
    # 11-01..11-05: check runs rewrote the night's ngr_ scratch, so NIH relinks and DataCite Work Funders failed closed.
    fence = ["openalex_dev.lab.ngr_", "openalex_dev.lab.ngrcheck_"]
    spark = FakeSpark()
    check = Nightly(spark, config(registry_prefix="openalex_dev.lab.ngr_", scratch_prefix="openalex_dev.lab.ngr_s_", stop_before_apply=True, check_scratch_prefix="openalex_dev.lab.ngrcheck_", write_fence=fence))
    assert check.r == "openalex_dev.lab.ngrcheck_"
    check.artifact("work_key_map", "SELECT 1 x")
    assert "openalex_dev.lab.ngrcheck_work_key_map" in spark.statements[-1][0]
    assert not any("openalex_dev.lab.ngr_s_" in s for s, _ in spark.statements)
    assert Nightly(FakeSpark(), config(scratch_prefix="openalex_dev.lab.ngr_s_", check_scratch_prefix="openalex_dev.lab.ngrcheck_", write_fence=fence)).r == "openalex_dev.lab.ngr_s_"


def test_check_run_refuses_the_nights_scratch():
    with pytest.raises(RuntimeError, match="CHECK_SCRATCH_PREFIX_REQUIRED"):
        Nightly(FakeSpark(), config(stop_before_apply=True))
    for prefix in ("dev.lab.ngr_s_", "dev.lab.ngr_s_check_", "dev.lab.ngr_"):   # the same, inside it, or around it
        with pytest.raises(RuntimeError, match="CHECK_RUN_WOULD_WRITE_NIGHTLY_SCRATCH"):
            Nightly(FakeSpark(), config(stop_before_apply=True, check_scratch_prefix=prefix))


def test_a_check_run_writes_only_in_dev():
    # 22 Nov: a check run on the served registry gave out 91,102 ids, 60,486 of them never published.
    import json
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    assert Nightly(FakeSpark(), cfg, "1").r == cfg["scratch_prefix"]       # the night itself runs
    dev = dict(stop_before_apply=True, legacy_lock=None, registry_prefix="openalex_dev.lab.r_", check_scratch_prefix="openalex_dev.lab.c_", write_fence=["openalex_dev.lab."])
    for wrong in (dict(write_fence=cfg["write_fence"]), dict(write_fence=["openalex_dev.lab.", "openalex.awards.award_"]),
                  dict(write_fence=["OpenAlex.awards."]), dict(write_fence=["awards."]), dict(write_fence=[" openalex.awards."]),
                  dict(registry_prefix=cfg["registry_prefix"]), dict(check_scratch_prefix="openalex.awards.award_")):
        spark = FakeSpark()
        with pytest.raises(RuntimeError, match="CHECK_RUN_WRITES_OUTSIDE_DEV"):
            Nightly(spark, {**cfg, **dev, **wrong}, "1")
        assert not spark.statements
    assert Nightly(FakeSpark(), {**cfg, **dev}, "1").r == "openalex_dev.lab.c_"


# ---------- notebook order ----------
def calls_in_order(path):
    tree = ast.parse(path.read_text())
    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            f = node.func
            if isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name):
                names.append((node.lineno, f"{f.value.id}.{f.attr}"))
    return [n for _, n in sorted(names)]


def test_notebook_orders_checks_before_state_change_and_swap_before_search():
    order = calls_in_order(ROOT / "NightlyGrants.py")
    idx = {name: order.index(name) for name in ("c.start", "c.bind_inputs", "build_awards.run", "work_awards.run", "create_api.run",
                                                "sync_awards.stage", "build_awards.apply", "c.swap", "sync_awards.publish")}
    assert idx["c.start"] < idx["c.bind_inputs"] < idx["build_awards.run"] < idx["work_awards.run"] < idx["create_api.run"]
    assert idx["create_api.run"] < idx["sync_awards.stage"] < idx["build_awards.apply"] < idx["c.swap"] < idx["sync_awards.publish"]


# ---------- search ----------
class FakeES:
    def __init__(self, fail_ids=(), status=500):
        self.fail_ids, self.status, self.actions = set(fail_ids), status, []
        outer = self

        class Elasticsearch:
            def __init__(self, **kwargs):
                pass

        class helpers:
            @staticmethod
            def streaming_bulk(client, actions, **kwargs):
                for action in actions:
                    outer.actions.append(action)
                    ok = action["_id"] not in outer.fail_ids
                    yield ok, {action["_op_type"]: {"status": 200 if ok else outer.status}}

        self.Elasticsearch, self.helpers = Elasticsearch, helpers


def row(**values):
    return types.SimpleNamespace(**values)


def test_es_actions_and_redirect_shape():
    fake = FakeES()
    sync_awards.partition_writer("h", "awards-v4", "awards", es=fake)([row(id="https://openalex.org/G1", document_json='{"a":1}')])
    sync_awards.partition_writer("h", "merge-awards", "redirects", es=fake)([row(old_id=2, canonical_id=3)])
    assert fake.actions[0] == {"_op_type": "index", "_index": "awards-v4", "_id": "https://openalex.org/G1", "_source": {"a": 1}}
    assert fake.actions[1]["_source"] == {"id": "https://openalex.org/G2", "merge_into_id": "https://openalex.org/G3"}


def test_bulk_failure_raises_but_delete_404_is_fine():
    with pytest.raises(RuntimeError, match="BULK_FAILED"):
        sync_awards.partition_writer("h", "i", "awards", es=FakeES(fail_ids={"x"}))([row(id="x", document_json="{}")])
    sync_awards.partition_writer("h", "i", "delete", deleting=True, es=FakeES(fail_ids={"x"}, status=404))([row(id="x")])


def test_publish_order_documents_redirects_deletes():
    events = []

    class FakeSearch:
        awards, redirects = "awards-v4", "merge-awards"

        def write(self, query, index, mode, deleting=False):
            events.append(("write", mode))

        def refresh(self, kind):
            events.append(("refresh", kind))

        def observed(self, kind):
            events.append(("observe", kind))
            return "dev.lab.ngr_s_observed_" + kind

    c = Nightly(FakeSpark(), config())
    sync_awards.publish(c, FakeSearch())
    writes = [e[1] for e in events if e[0] == "write"]
    assert writes == ["awards", "redirects", "delete"]
    # every write is followed by a refresh and an observation before the next write
    assert events.index(("write", "redirects")) > events.index(("observe", "awards"))
    assert events.index(("write", "delete")) > events.index(("observe", "redirects"))
    assert {"ACTIVE_AWARD_DOC_MISSING", "REDIRECT_MAPPING_MISMATCH", "DELETIONS_VERIFIED", "EXPECTED_AWARDS_VERIFIED"} <= set(c.checks)
    assert c.counts["redirects_unmerged"] == 0 and "UNMERGE_FUSE" not in c.checks   # a normal night: nothing more is written


class UnmergeSearch:
    """publish() against a merge index that still holds documents of ids ACTIVE again tonight (an un-merge)."""
    awards, redirects = "awards-v4", "merge-awards"

    def __init__(self):
        self.events = []

    def write(self, query, index, mode, deleting=False):
        self.events.append(("write", index, mode, deleting, " ".join(query.split())))

    def refresh(self, kind):
        self.events.append(("refresh", kind))

    def observed(self, kind):
        self.events.append(("observe", kind))
        return "dev.lab.ngr_s_observed_" + kind


def test_unmerged_redirect_documents_are_deleted_then_verified():
    c = Nightly(FakeSpark(counts={"dev.lab.ngr_s_redirects_unmerged": 10877}), config())
    s = UnmergeSearch()
    sync_awards.publish(c, s)
    writes = [e for e in s.events if e[0] == "write"]
    assert [w[2] for w in writes] == ["awards", "redirects", "delete", "delete"]
    assert writes[2][1:] == ("merge-awards", "delete", True, "SELECT id FROM dev.lab.ngr_s_redirects_unmerged")
    assert writes[3][1] == "awards-v4"                       # the stale-award deletes are unchanged
    q =" ".join(next(st for st, _ in c.spark.statements if "ngr_s_redirects_unmerged USING DELTA" in st).split())
    assert "FROM dev.lab.ngr_s_observed_redirects o JOIN dev.lab.ngr_s_state_candidate e" in q and "WHERE e.status='ACTIVE'" in q
    # the index is observed again after the delete, and the exact mapping check reads that observation
    i = s.events.index(("write", "merge-awards", "delete", True, "SELECT id FROM dev.lab.ngr_s_redirects_unmerged"))
    assert s.events[i + 1:i + 3] == [("refresh", "redirects"), ("observe", "redirects")]
    assert c.checks["UNMERGE_FUSE"] and c.checks["REDIRECT_MAPPING_MISMATCH"]
    assert c.counts["redirects_unmerged"] == 10877


def test_unmerge_fuse_stops_before_any_redirect_delete():
    class Over(FakeSpark):
        def sql(self, statement, args=None):
            if "HAVING n>50000" in statement:
                self.statements.append((statement, {}))
                return Result([types.SimpleNamespace(n=60000)])
            return super().sql(statement, args)
    c = Nightly(Over(counts={"dev.lab.ngr_s_redirects_unmerged": 60000}), config())
    s = UnmergeSearch()
    with pytest.raises(RuntimeError, match="UNMERGE_FUSE"):
        sync_awards.publish(c, s)
    assert [e[2] for e in s.events if e[0] == "write"] == ["awards", "redirects"]
    # config unmerge_fuse raises the line for one night (the fake answers only the default line's query with a row)
    c = Nightly(Over(counts={"dev.lab.ngr_s_redirects_unmerged": 60000}), config(unmerge_fuse=70000))
    sync_awards.publish(c, UnmergeSearch())
    assert c.checks["UNMERGE_FUSE"]


def test_no_release_wrapper_left():
    for f in ("build_awards.py", "work_awards.py", "create_api.py", "sync_awards.py", "nightly_runtime.py"):
        text = (ROOT / "lib" / f).read_text()
        for bad in ("c.phase(", "c.inject(", "previous_outputs", "award_runs", "VERSION AS OF {int(pin", "works_barrier", "gtr_deferred"):
            assert bad not in text, (f, bad)


# ---------- review fixes (Codex r1) ----------
class HistorySpark(FakeSpark):
    def __init__(self, ops):
        super().__init__()
        self.ops = ops                                   # newest first: [(version, operation[, recent[, past_time_travel]])]

    def sql(self, statement, args=None):
        self.statements.append((statement, dict(args or {})))
        if "DESCRIBE HISTORY" in statement:
            return Result([types.SimpleNamespace(version=x[0], timestamp="t", operation=x[1], maintenance=x[1] in MAINTENANCE_OPS,
                                                 recent=x[2] if len(x) > 2 else True, past_time_travel=x[3] if len(x) > 3 else False)
                           for x in self.ops])
        return Result()

    def views(self):
        return [s for s, _ in self.statements if "VERSION AS OF" in s]


def bound_version(ops):
    spark = HistorySpark(ops)
    Nightly(spark, config()).bind("raw", "a.b.raw")
    return spark.views()[-1].rsplit(" ", 1)[-1]


# What openalex.works.is_maintenance_op (walden notebooks/maintenance/is_maintenance_op.sql) answers TRUE for, as far as these tests use it
MAINTENANCE_OPS = {"OPTIMIZE", "VACUUM START", "VACUUM END", "COMPUTE STATS", "SET TBLPROPERTIES"}


def test_bind_skips_a_trailing_producer_delete():
    assert bound_version([(12, "DELETE"), (11, "WRITE"), (10, "DELETE")]) == "11"
    assert bound_version([(13, "OPTIMIZE"), (12, "DELETE"), (11, "WRITE")]) == "11"
    assert bound_version([(13, "OPTIMIZE"), (12, "WRITE"), (11, "DELETE")]) == "13"
    assert bound_version([(5, "MERGE")]) == "5"


def test_bind_asks_the_shared_maintenance_rule():
    # 2 Nov: awards_api got COMPUTE STATS and SET TBLPROPERTIES commits; the old list missed both, so a stats commit after a
    # recent DELETE counted as data and the run bound the post-DELETE half-rewrite (oxjob #1997 / #1875)
    assert bound_version([(14, "COMPUTE STATS"), (13, "SET TBLPROPERTIES"), (12, "DELETE"), (11, "WRITE")]) == "11"
    spark = HistorySpark([(5, "MERGE")])
    Nightly(spark, config()).bind("raw", "a.b.raw")
    assert any("openalex.works.is_maintenance_op(operation) maintenance" in s for s, _ in spark.statements)


def test_bind_reads_an_old_lone_delete():
    # 10-09: openalex.funders.funders ended in a 4-day-old DELETE; the version before it was past time travel, so skipping failed the run
    assert bound_version([(41, "DELETE", False), (40, "OPTIMIZE", False), (39, "UPDATE", False)]) == "41"
    assert bound_version([(42, "OPTIMIZE", True), (41, "DELETE", False), (40, "WRITE", False)]) == "42"
    assert bound_version([(12, "DELETE", True), (11, "WRITE", False)]) == "11"
    # 1 Dec: award_topics_v2 ended in a DELETE 4 h old, after a 16 Nov VACUUM past time travel: the DELETE is the final state
    assert bound_version([(6, "DELETE", True), (5, "VACUUM END", False, True), (4, "WRITE", False, True)]) == "6"


def test_run_id_required_when_configured():
    with pytest.raises(RuntimeError, match="DATABRICKS_RUN_ID_REQUIRED"):
        Nightly(FakeSpark(), config(require_databricks_run_id=True))
    Nightly(FakeSpark(), config(require_databricks_run_id=True), databricks_run_id=42)


def test_legacy_lock_must_be_free():
    class Held(FakeSpark):
        def sql(self, statement, args=None):
            if "award_registry_lock" in statement:
                return Result([types.SimpleNamespace(holder="x")])
            return super().sql(statement, args)
    with pytest.raises(RuntimeError, match="LEGACY_REGISTRY_LOCK_HELD"):
        Nightly(Held(), config(legacy_lock="openalex.awards.award_registry_lock")).start()


def test_job_passes_run_id():
    text = (ROOT.parents[2] / "jobs" / "nightly_grants.yaml").read_text()
    assert 'databricks_run_id: "{{job.run_id}}"' in text
    assert "max_concurrent_runs: 1" in text and ("pause_status: PAUSED" in text or "pause_status: UNPAUSED" in text)


# ---------- per-source completeness on raw rows (F1, 10-01) ----------
class ReceiptSpark(FakeSpark):
    def __init__(self, last_run=None, unreadable=False):
        super().__init__()
        self.last_run, self.unreadable = last_run, unreadable

    def sql(self, statement, args=None):
        self.statements.append((statement, dict(args or {})))
        if "FROM dev.lab.ngr_award_nightly_runs WHERE status LIKE 'SUCCEEDED%'" in statement:
            return Result([types.SimpleNamespace(details_json=self.last_run)] if self.last_run else [])
        if statement.startswith("SELECT count(*) FROM (") and self.unreadable:
            raise Exception("DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION")
        return Result()


def receipts_sql(spark):
    return next(s for s, _ in spark.statements if "ngr_s_receipts" in s and s.startswith("CREATE"))


def test_receipts_count_raw_rows_against_last_runs_versions():
    import json
    run = json.dumps(dict(versions=dict(raw=dict(relation="a.b.raw", version=7), gtr=dict(relation="a.b.gtr", version=3))))
    spark = ReceiptSpark(last_run=run)
    c = Nightly(spark, config())
    c.family_receipts()
    q = receipts_sql(spark)
    assert "SELECT provenance family,count(*) cur_n FROM raw_v GROUP BY 1" in q
    assert "FROM a.b.raw VERSION AS OF 7 GROUP BY 1" in q and "FROM a.b.gtr VERSION AS OF 3 WHERE work_id IS NOT NULL" in q
    assert "observations o" not in q                      # never the deduplicated observation count
    assert "coalesce(cur_n,0)>=0.98*coalesce(prev_n,0) coverage_complete" in q
    assert c.counts["_source_baseline"] == "raw v7, gtr v3"


def test_no_successful_run_yet_skips_the_ratio_and_records_why():
    spark = ReceiptSpark(last_run=None)
    c = Nightly(spark, config())
    c.family_receipts()
    assert "true coverage_complete" in receipts_sql(spark)
    assert c.counts["_source_baseline"] == "none: no successful run yet"
    assert c.counts["_source_ratio"] == dict(default=0.98, overrides={}, allow_missing_source_baseline=False)


def test_unreadable_baseline_stops_the_night_unless_allowed():
    import json
    good = json.dumps(dict(versions=dict(raw=dict(relation="a.b.raw", version=7), gtr=dict(relation="a.b.gtr", version=3))))
    for last, unreadable, why in ((good, True, "unavailable"), (json.dumps(dict(versions={})), False, "none: last run did not record")):
        spark = ReceiptSpark(last_run=last, unreadable=unreadable)
        c = Nightly(spark, config())
        try:
            c.family_receipts()
            raise AssertionError("expected SOURCE_BASELINE_UNREADABLE")
        except RuntimeError as exc:
            assert str(exc).startswith("SOURCE_BASELINE_UNREADABLE: " + why)
        spark = ReceiptSpark(last_run=last, unreadable=unreadable)
        c = Nightly(spark, config(allow_missing_source_baseline=True))
        c.family_receipts()
        assert "true coverage_complete" in receipts_sql(spark)
        assert c.counts["_source_ratio"]["allow_missing_source_baseline"] is True


def test_effective_ratios_are_recorded():
    import json
    run = json.dumps(dict(versions=dict(raw=dict(relation="a.b.raw", version=7), gtr=dict(relation="a.b.gtr", version=3))))
    spark = ReceiptSpark(last_run=run)
    c = Nightly(spark, config(source_min_ratio_overrides={"gtr_legacy": 0.95}))
    c.family_receipts()
    assert c.counts["_source_ratio"] == dict(default=0.98, overrides={"gtr_legacy": 0.95}, allow_missing_source_baseline=False)
    assert "CASE family WHEN 'gtr_legacy' THEN 0.95 ELSE 0.98 END" in receipts_sql(spark)

# ---------- new funders added after the basis (auto-add, 10-01) ----------
class FunderSpark(FakeSpark):
    """Basis has columns funder_id, merge_into_id, display_name, ror_id; live lacks ror_id."""
    def __init__(self):
        super().__init__()
        self.views = {}

    def table(self, name):
        cols = {"funders_v": ["funder_id", "merge_into_id", "display_name", "ror_id"],
                "live_funders_v": ["funder_id", "merge_into_id", "display_name"]}[name]
        return types.SimpleNamespace(schema=types.SimpleNamespace(fields=[types.SimpleNamespace(name=c) for c in cols]))

    def sql(self, statement, args=None):
        self.statements.append((statement, dict(args or {})))
        if "DESCRIBE HISTORY" in statement:
            return Result([types.SimpleNamespace(version=7, timestamp="t", operation="WRITE", maintenance=False)])
        if statement.startswith("SELECT count(*) n"):
            return Result([types.SimpleNamespace(n=0)])
        view = self

        class Frame(Result):
            def createOrReplaceTempView(self, name):
                view.views[name] = statement
        return Frame()


def test_new_unmerged_funders_are_added_and_nothing_else():
    spark = FunderSpark()
    c = Nightly(spark, config(live_funders="openalex.funders.funders"))
    c.versions["funders"] = dict(relation="openalex.awards.award_funders_basis", version=34)
    c.add_new_funders()
    added = next(s for s, _ in spark.statements if "ngr_s_funder_additions" in s and s.startswith("CREATE"))
    assert "LEFT ANTI JOIN openalex.awards.award_funders_basis VERSION AS OF 34 b ON b.funder_id=l.funder_id" in added
    assert "WHERE l.merge_into_id IS NULL" in added           # a merged new row is never added (merges need review)
    assert "NULL AS ror_id" in added and "l.display_name" in added
    assert spark.views["funders_v"] == ("SELECT * FROM openalex.awards.award_funders_basis VERSION AS OF 34 "
                                        "UNION ALL SELECT * FROM dev.lab.ngr_s_funder_additions")
    assert "funders_auto_added" in c.counts and "funder_merges_pending_basis_update" in c.counts


def test_without_live_funders_the_basis_is_used_alone():
    import inspect
    src = inspect.getsource(Nightly.derive_inputs)
    assert 'if self.config.get("live_funders"):\n            self.add_new_funders()' in src


# ---------- sub-award search mapping preflight (10-01, Codex validation) ----------
def _field_mapping(overrides=None):
    resp = {"awards-v4": {"mappings": {}}}
    for f, m in sync_awards.AWARD_FIELD_MAPPINGS.items():
        m = dict(m, **(overrides or {}).get(f, {}))
        resp["awards-v4"]["mappings"][f] = {"full_name": f, "mapping": {f.split(".")[-1]: m}}
    return resp


def test_award_mapping_matches_the_provisioned_index():
    assert sync_awards.mapping_mismatches(_field_mapping(), "awards-v4") == []
    assert len(sync_awards.AWARD_FIELD_MAPPINGS) == 36     # 25 sub-award fields + 4 investigator author ids + 4 institution ids (#1847) + keyword and SDG ids (#2125)


def test_an_unprovisioned_investigator_author_id_stops_the_sync():
    resp = _field_mapping({"investigators_full.author.id": {"type": "text"}})
    del resp["awards-v4"]["mappings"]["lead_investigator.author.id"]
    assert sync_awards.mapping_mismatches(resp, "awards-v4") == ["investigators_full.author.id", "lead_investigator.author.id"]


def test_an_unmapped_investigator_institution_id_stops_the_sync():
    resp = _field_mapping()
    del resp["awards-v4"]["mappings"]["investigators.institutions.id"]
    assert sync_awards.mapping_mismatches(resp, "awards-v4") == ["investigators.institutions.id"]


def test_award_mapping_mismatch_or_missing_field_is_reported():
    resp = _field_mapping({"sub_awards_full.id": {"type": "text"}})
    del resp["awards-v4"]["mappings"]["sub_awards_count"]
    assert sync_awards.mapping_mismatches(resp, "awards-v4") == ["sub_awards_count", "sub_awards_full.id"]
