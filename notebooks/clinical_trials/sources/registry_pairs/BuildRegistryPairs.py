# Databricks notebook source
# MAGIC %md
# MAGIC # Registry pairs: which ISRCTN and ClinicalTrials.gov registrations are one trial (oxjob #3265)
# MAGIC
# MAGIC Runs nightly before the clinical-trials build's ids stage. Reads both registries from bronze
# MAGIC (`clinical_trials_raw`), finds every pair where one record cites the other's number, and decides each with the
# MAGIC join rule (`pair_rule.py`, SCHEMA § 11). Pairs the rule holds go to the model review (`pair_judge.py`, rubric v2,
# MAGIC Opus 5.5 through `ai_query`): a pair groups only when the model says same with high confidence, and a verdict
# MAGIC stands until either record's cited numbers change. Apart is the default.
# MAGIC
# MAGIC Writes `registry_pairs` (one row per pair in each direction) and appends new verdicts to
# MAGIC `registry_pair_verdicts` (seeded from the 10 Dec 2026 review). Refuses to publish when the grouped pairs fall
# MAGIC more than 5% below the last run's.

# COMMAND ----------

import datetime as dt
import json
import os
import sys

import pandas as pd

HERE = os.getcwd()
ISRCTN_DIR = os.path.join(HERE, "..", "isrctn")
sys.path[:0] = [HERE, ISRCTN_DIR]
import pair_judge  # noqa: E402
import pair_rule  # noqa: E402

dbutils.widgets.text("schema", "openalex.clinical_trials", "catalog.schema")
dbutils.widgets.text("table_prefix", "", "'' in production; 'dev_' writes dev_registry_pairs etc.")
dbutils.widgets.text("max_judge", "200", "most held pairs the model reviews in one run")
dbutils.widgets.text("model", "databricks-claude-opus-5-5", "serving endpoint (the gate ran on this model)")
SCHEMA = dbutils.widgets.get("schema")
PREFIX = dbutils.widgets.get("table_prefix")
MAX_JUDGE = int(dbutils.widgets.get("max_judge"))
MODEL = dbutils.widgets.get("model")
assert PREFIX in ("", "dev_"), PREFIX
RAW = f"{SCHEMA}.clinical_trials_raw"
PAIRS = f"{SCHEMA}.{PREFIX}registry_pairs"
VERDICTS = f"{SCHEMA}.{PREFIX}registry_pair_verdicts"
DROP_FUSE = 0.95
NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

# Module texts for the workers (they can't see this folder): written to a temp dir there and imported.
FILES = {name: open(os.path.join(d, name), encoding="utf-8").read()
         for d, name in ((ISRCTN_DIR, "parse_isrctn.py"), (HERE, "pair_rule.py"))}

# COMMAND ----------


def _sides(kind):
    files = FILES

    def run(batches):
        import hashlib, importlib, json as j, os as o, sys as s, tempfile
        import pandas as pd_
        folder = o.path.join(tempfile.gettempdir(), "pairs_" + hashlib.sha256("".join(files.values()).encode()).hexdigest()[:12])
        if folder not in s.path:
            o.makedirs(folder, exist_ok=True)
            for name, text in files.items():
                path = o.path.join(folder, name)
                if not o.path.exists(path):
                    tmp = path + f".{o.getpid()}"
                    with open(tmp, "w", encoding="utf-8") as f:
                        f.write(text)
                    o.replace(tmp, path)
            s.path.insert(0, folder)
        pr = importlib.import_module("pair_rule")
        for b in batches:
            out = []
            for r in b.itertuples(index=False):
                try:
                    side = pr.isrctn_side(r.raw) if kind == "isrctn" else pr.nct_side(r.raw)
                    out.append((r.registration_number, r.rights, j.dumps(side) if side else None, None))
                except Exception as e:  # counted below: a record that can't be read makes its pairs "record not found"
                    out.append((r.registration_number, r.rights, None, f"{type(e).__name__}: {e}"[:300]))
            yield pd_.DataFrame(out, columns=["number", "rights", "side", "error"])
    return run


SIDE_SCHEMA = "number string, rights string, side string, error string"
isr_rows = (spark.sql(f"""SELECT registration_number, rights, raw FROM {RAW}
                          WHERE registry = 'isrctn' AND source_removed_at IS NULL""")
            .repartition(32).mapInPandas(_sides("isrctn"), SIDE_SCHEMA).collect())
isr = {r.number: json.loads(r.side) if r.side else None for r in isr_rows}
rights = {r.number: r.rights for r in isr_rows}
bad_i = [r for r in isr_rows if r.error]
cited = sorted({n for s in isr.values() if s for n in s["ncts"]})
print(f"ISRCTN: {len(isr)} live records, {len(bad_i)} unreadable, {len(cited)} NCT numbers cited")
assert len(isr) > 20000, "too few ISRCTN records in bronze: refusing to decide pairs from a partial registry"
assert len(bad_i) <= 0.001 * len(isr), bad_i[:3]

spark.createDataFrame([(n,) for n in cited] or [("",)], "nct string").createOrReplaceTempView("pairs_cited_ncts")
nct_rows = (spark.sql(f"""SELECT r.registration_number, r.rights, r.raw FROM {RAW} r
                          WHERE r.registry = 'nct' AND r.source_removed_at IS NULL
                            AND (r.raw ILIKE '%isrctn%' OR r.registration_number IN (SELECT nct FROM pairs_cited_ncts))""")
            .repartition(16).mapInPandas(_sides("nct"), SIDE_SCHEMA).collect())
ct = {r.number: json.loads(r.side) for r in nct_rows if r.side}
bad_n = [r for r in nct_rows if r.error]
print(f"ClinicalTrials.gov: {len(ct)} records mention ISRCTN or are cited, {len(bad_n)} unreadable")
assert len(bad_n) <= 0.01 * max(1, len(nct_rows)), bad_n[:3]

# COMMAND ----------

rows = pair_rule.decide(isr, ct)
# Pairs the ids stage grouped whose cross-reference went away: held, so the model check judges them and the ids stage
# splits or keeps them (oxjob #3257, work/GROUPING.md). Live records only; the rule's own rows win.
KEYS = f"{SCHEMA}.{PREFIX}trial_keys"
if spark.catalog.tableExists(KEYS):
    seen = {(r["isrctn"], r["nct"]) for r in rows}
    # the signature carries both records' content, so a verdict is asked again whenever either record changes
    gone = [g for g in spark.sql(f"""SELECT i.registration_number isrctn, n.registration_number nct,
          substr(sha2(concat(ri.raw, '|', rn.raw), 256), 1, 16) h
        FROM {KEYS} i JOIN {KEYS} n ON n.stable_id = i.stable_id AND n.registry = 'nct'
        JOIN {RAW} rn ON rn.registry = 'nct' AND rn.registration_number = n.registration_number AND rn.source_removed_at IS NULL
        JOIN {RAW} ri ON ri.registry = 'isrctn' AND ri.registration_number = i.registration_number AND ri.source_removed_at IS NULL
        WHERE i.registry = 'isrctn'""").collect() if isr.get(g.isrctn) and (g.isrctn, g.nct) not in seen]
    rows += [{"isrctn": g.isrctn, "nct": g.nct, "decision": "hold", "hold_reason": "cross-reference gone",
              "evidence": "grouped before", "conflicts": [], "scores": None, "signature": f"{g.isrctn}|{g.nct}|gone:{g.h}"} for g in gone]
    print(f"grouped pairs whose cross-reference went away: {len(gone)} (held for the model check)")
print("rule:", pd.Series([r["decision"] + ":" + str(r["hold_reason"]) for r in rows]).value_counts().to_dict())

# Verdicts: seeded once from the 10 Dec review; a verdict counts only for the signature it was given on.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {VERDICTS} (isrctn STRING, nct STRING, signature STRING, verdict STRING,
  confidence STRING, judge STRING, reason STRING, judged_at TIMESTAMP)
  COMMENT 'Model verdicts on held ISRCTN-ClinicalTrials.gov pairs (oxjob #3265, rubric in pair_judge.py)'""")
if spark.table(VERDICTS).limit(1).count() == 0:
    seed = json.load(open(os.path.join(HERE, "seed_verdicts_2026-12-10.json"), encoding="utf-8"))
    spark.createDataFrame(pd.DataFrame([{**s, "judged_at": pd.Timestamp(s["judged_at"])} for s in seed])).select(
        "isrctn", "nct", "signature", "verdict", "confidence", "judge", "reason", "judged_at").write.mode("append").saveAsTable(VERDICTS)
    print(f"seeded {len(seed)} verdicts")
verdicts = {}
for v in spark.table(VERDICTS).orderBy("judged_at").collect():   # the latest verdict for a signature wins
    verdicts[(v.isrctn, v.nct, v.signature)] = v.asDict()

todo = [r for r in rows if r["decision"] == "hold" and r["hold_reason"] != "record not found"
        and (r["isrctn"], r["nct"], r["signature"]) not in verdicts]
print(f"held pairs without a verdict on their current signature: {len(todo)} (reviewing at most {MAX_JUDGE})")
todo = todo[:MAX_JUDGE]

# COMMAND ----------

if todo:
    raws = {(r.registry, r.registration_number): r.raw for r in spark.sql(f"""
        SELECT registry, registration_number, raw FROM {RAW} WHERE source_removed_at IS NULL AND
        ((registry = 'isrctn' AND registration_number IN ({",".join(repr(r["isrctn"]) for r in todo)})) OR
         (registry = 'nct' AND registration_number IN ({",".join(repr(r["nct"]) for r in todo)})))""").collect()}
    prompts = [(i, pair_judge.prompt(raws[("isrctn", r["isrctn"])], raws[("nct", r["nct"])]))
               for i, r in enumerate(todo) if ("isrctn", r["isrctn"]) in raws and ("nct", r["nct"]) in raws]
    spark.createDataFrame(prompts, "i int, prompt string").createOrReplaceTempView("pairs_prompts")
    answers = {a.i: a for a in spark.sql(f"""SELECT i, ai_query('{MODEL}', prompt, failOnError => false) AS r
                                             FROM pairs_prompts""").collect()}
    new = []
    for i, r in enumerate(todo):
        a = answers.get(i)
        v = pair_judge.parse_verdict(a.r.result) if a is not None and a.r is not None else None
        if v is None:
            continue   # an error or an unreadable answer: no verdict, the pair stays held and is asked again next run
        new.append({"isrctn": r["isrctn"], "nct": r["nct"], "signature": r["signature"], **v,
                    "judge": f"{MODEL} {pair_judge.RUBRIC_VERSION}", "judged_at": NOW})
    print(f"model verdicts: {len(new)} of {len(todo)} asked")
    if new:
        spark.createDataFrame(pd.DataFrame(new)).select("isrctn", "nct", "signature", "verdict", "confidence", "judge",
                                                        "reason", "judged_at").write.mode("append").saveAsTable(VERDICTS)
        for v in new:
            verdicts[(v["isrctn"], v["nct"], v["signature"])] = v

# COMMAND ----------

current = {(r["isrctn"], r["nct"]): r["signature"] for r in rows}
final = pair_rule.apply_verdicts(rows, {(i, n): v for (i, n, s), v in verdicts.items() if current.get((i, n)) == s})
out = []
for r in final:
    judged = verdicts.get((r["isrctn"], r["nct"], r["signature"]))
    for reg, num, preg, pnum, prights in (("isrctn", r["isrctn"], "nct", r["nct"], None),
                                          ("nct", r["nct"], "isrctn", r["isrctn"], rights.get(r["isrctn"]))):
        out.append({"registry": reg, "registration_number": num, "partner_registry": preg, "partner_number": pnum,
                    "decision": r["decision"], "evidence": r["evidence"], "partner_rights": prights,
                    "rule_version": pair_rule.RULE_VERSION, "decided_at": NOW,
                    "judge": judged["judge"] if judged else None, "hold_reason": r["hold_reason"],
                    # the model's verdict on the pair as it stands (current signature); the ids stage splits an
                    # already-grouped pair only on different/high (oxjob #3257, work/GROUPING.md)
                    "verdict": judged["verdict"] if judged else None,
                    "confidence": judged["confidence"] if judged else None})
groups = sum(1 for r in final if r["decision"] == "group")
print(f"pairs: {groups} group, {len(final) - groups} held")

if spark.catalog.tableExists(PAIRS):
    before = spark.sql(f"SELECT count(*) n FROM {PAIRS} WHERE registry = 'isrctn' AND decision = 'group'").first().n
    if before and groups < DROP_FUSE * before:
        raise RuntimeError(f"PAIRS_DROP_FUSE: {groups} grouped pairs against {before} last run (more than 5% fewer); "
                           "nothing published. Check bronze and the rule before re-running.")
(spark.createDataFrame(out, "registry string, registration_number string, partner_registry string, "
                      "partner_number string, decision string, evidence string, partner_rights string, rule_version "
                      "string, decided_at timestamp, judge string, hold_reason string, verdict string, confidence string")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PAIRS))
spark.sql(f"COMMENT ON TABLE {PAIRS} IS 'ISRCTN-ClinicalTrials.gov registration pairs, one row per pair in each "
          f"direction; decision group or hold (oxjob #3265, pair_rule.py {pair_rule.RULE_VERSION})'")
dbutils.notebook.exit(json.dumps({"groups": groups, "held": len(final) - groups, "judged": len(todo)}))
