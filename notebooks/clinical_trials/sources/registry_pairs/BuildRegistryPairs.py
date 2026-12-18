# Databricks notebook source
# MAGIC %md
# MAGIC # Registry pairs: which registrations of different registries are one trial (oxjob #3265)
# MAGIC
# MAGIC Runs nightly before the clinical-trials build's ids stage. Reads both registries from bronze
# MAGIC (`clinical_trials_raw`), finds every pair where one record cites the other's number, and decides each with the
# MAGIC join rule (`pair_rule.py`, SCHEMA § 11). Pairs the rule holds go to the model review (`pair_judge.py`, rubric v2,
# MAGIC Opus 5.5 through `ai_query`): a pair groups only when the model says same with high confidence, and a verdict
# MAGIC stands until either record's cited numbers change. Apart is the default.
# MAGIC
# MAGIC Every other pair of registries `sources.csv` serves is decided by `pair_any.py` (the same rule, plus shared EU trial
# MAGIC numbers, sponsor protocol codes and near titles in any language, `title_neighbors.py`, as candidates) and reviewed
# MAGIC with `pair_judge_any.py`; its verdicts are in `registry_pair_verdicts_any`, and a "same" of medium confidence is read
# MAGIC again by a model of another family. With only ISRCTN and ClinicalTrials.gov
# MAGIC served, that part does nothing.
# MAGIC
# MAGIC Writes `registry_pairs` (one row per pair in each direction) and appends new verdicts to
# MAGIC `registry_pair_verdicts` (seeded from the 10 Dec 2026 review). Refuses to publish when the grouped pairs of any two
# MAGIC registries fall more than 5% below the last run's.

# COMMAND ----------

import collections
import datetime as dt
import json
import os
import sys

import pandas as pd
from pyspark.sql import functions as F

HERE = os.getcwd()
ISRCTN_DIR = os.path.join(HERE, "..", "isrctn")
ROOT = os.path.join(HERE, "..", "..")
sys.path[:0] = [HERE, ISRCTN_DIR, os.path.join(ROOT, "sources", "common"), os.path.join(ROOT, "trial_build", "lib"),
                os.path.join(ROOT, "ingest", "lib")]
import last_look  # noqa: E402
import load_rules  # noqa: E402
import pair_any  # noqa: E402
import pair_judge  # noqa: E402
import pair_judge_any  # noqa: E402
import pair_rule  # noqa: E402
import silver  # noqa: E402
import title_neighbors  # noqa: E402
import udf_modules  # noqa: E402

dbutils.widgets.text("schema", "openalex.clinical_trials", "catalog.schema")
dbutils.widgets.text("table_prefix", "", "'' in production; 'dev_' (or dev<job>_) writes dev_registry_pairs etc.")
dbutils.widgets.text("max_judge", "200", "most held pairs the model reviews in one run")
dbutils.widgets.text("model", "databricks-claude-opus-5-5", "serving endpoint (the gate ran on this model)")
dbutils.widgets.text("second_model", "databricks-gpt-6-astra", "serving endpoint that reads the judge's medium-confidence 'same' pairs again")
dbutils.widgets.text("max_screen", "10000", "most near-title pairs the small model screens in one run")
dbutils.widgets.text("screen_model", "databricks-claude-haiku-5-5", "serving endpoint of the screen (measured on this model)")
dbutils.widgets.text("max_full", "0", "most doubtful pairs the judge reads again with both records whole (pair_judge_any.full_prompt) in one run")
dbutils.widgets.text("serve_also", "", "dev only: registries paired in this run beyond those sources.csv serves")
SCHEMA = dbutils.widgets.get("schema")
PREFIX = dbutils.widgets.get("table_prefix")
MAX_JUDGE = int(dbutils.widgets.get("max_judge"))
MODEL = dbutils.widgets.get("model")
SECOND_MODEL = dbutils.widgets.get("second_model")
MAX_SCREEN = int(dbutils.widgets.get("max_screen"))
SCREEN_MODEL = dbutils.widgets.get("screen_model")
MAX_FULL = int(dbutils.widgets.get("max_full"))
assert PREFIX == "" or PREFIX.startswith("dev"), PREFIX
SERVE_ALSO = {x.strip() for x in dbutils.widgets.get("serve_also").split(",") if x.strip()}
if SERVE_ALSO and not PREFIX:   # prod pairs only what sources.csv serves
    raise ValueError("serve_also is for dev runs (table_prefix set) only")
SOURCES = [s for s in load_rules.read_sources(os.path.join(ROOT, "ingest", "sources.csv"))
           if s["enabled"] and (s["served"] or s["registry"] in SERVE_ALSO)]
MORE = {s["registry"]: s["parser"] for s in SOURCES if s["registry"] not in pair_any.ANCHORS}   # decided by pair_any
RAW = f"{SCHEMA}.{PREFIX if MORE else ''}clinical_trials_raw"   # a dev run of a new registry reads dev bronze
PAIRS = f"{SCHEMA}.{PREFIX}registry_pairs"
VERDICTS = f"{SCHEMA}.{PREFIX}registry_pair_verdicts"
VERDICTS_ANY = f"{SCHEMA}.{PREFIX}registry_pair_verdicts_any"
NEIGHBORS = f"{SCHEMA}.{PREFIX}registry_title_neighbors"
VECTORS = f"{SCHEMA}.{PREFIX}registry_title_vectors"
TITLES_EN = f"{SCHEMA}.{PREFIX}registry_titles_en"
CARDS = f"{SCHEMA}.{PREFIX}registry_pair_cards"
SEEN = f"{SCHEMA}.{PREFIX}registry_pairs_seen"
LOOKS = f"{SCHEMA}.{PREFIX}registry_last_looks"
DROP_FUSE = 0.95
NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

# Module texts for the workers (they can't see this folder); parse_isrctn's bundle has the contract's renderer and lists.
FILES = {**silver.parser_bundle(os.path.join(ROOT, "trial_build", "lib"), {"parse_isrctn"}),
         **udf_modules.bundle(HERE, ["pair_rule.py"])}

# COMMAND ----------


def _sides(kind):
    files, ensure = FILES, udf_modules.make_ensure()

    def run(batches):
        import importlib, json as j
        import pandas as pd_
        ensure(files)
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
isr_rights = {f"isrctn:{r.number}": r.rights for r in isr_rows}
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

PAIR_SCHEMA = ("registry string, registration_number string, partner_registry string, partner_number string, decision string, "
               "evidence string, partner_rights string, rule_version string, decided_at timestamp, judge string, hold_reason string, "
               "verdict string, confidence string, held_out string")


def both_ways(a, b, rights, held_out, rule_version, row):
    """One pair as two rows, one from each registration's side. rights, held_out: by registration id."""
    for x, y in ((a, b), (b, a)):
        (reg, num), (preg, pnum) = x.split(":", 1), y.split(":", 1)
        yield {"registry": reg, "registration_number": num, "partner_registry": preg, "partner_number": pnum,
               "partner_rights": rights.get(y), "held_out": held_out.get(x), "rule_version": rule_version, "decided_at": NOW,
               **{k: row.get(k) for k in ("decision", "evidence", "judge", "hold_reason", "verdict", "confidence")}}


current = {(r["isrctn"], r["nct"]): r["signature"] for r in rows}
final = pair_rule.apply_verdicts(rows, {(i, n): v for (i, n, s), v in verdicts.items() if current.get((i, n)) == s})
out = []
for r in final:
    judged = verdicts.get((r["isrctn"], r["nct"], r["signature"]))
    # verdict: the model's on the pair as it stands (current signature); the ids stage splits an already-grouped pair only
    # on different/high (oxjob #3257, work/GROUPING.md)
    out += both_ways(f"isrctn:{r['isrctn']}", f"nct:{r['nct']}", isr_rights, {}, pair_rule.RULE_VERSION,
                     {**r, **{k: judged[k] if judged else None for k in ("judge", "verdict", "confidence")}})

# COMMAND ----------

# Every other pair of served registries (pair_any.py). Sides come from each registry's own parser; ClinicalTrials.gov's
# from two modules of its record, kept only when it shares a number, an EU trial number, a protocol code or a title with
# one of the others, or their titles mean nearly the same.
any_rows, judged_any, judged_full, seconded, screened, left_open, held_out = [], 0, 0, 0, 0, 0, {}
if MORE:
    LIB = os.path.join(ROOT, "trial_build", "lib")
    parser_files = {**silver.parser_bundle(LIB, set(MORE.values()) | {"parse_isrctn", "ctgov_parse"}),
                    **udf_modules.bundle(HERE, ["pair_rule.py", "pair_any.py", "pair_judge.py", "pair_judge_any.py"]),
                    **udf_modules.bundle(LIB, ["trial_groups.py"])}

    def _on_workers(files, parsers, want):
        """want 'side': a record's pair side and join keys. want 'card': what the model reviews are shown of it."""
        ensure = udf_modules.make_ensure()

        def run(batches):
            import importlib, json as j
            import pandas as pd_
            ensure(files)
            pa, ja = importlib.import_module("pair_any"), importlib.import_module("pair_judge_any")
            mods = {reg: importlib.import_module(name) for reg, name in parsers.items()}
            for b in batches:
                out = []
                for r in b.itertuples(index=False):
                    if want == "card":   # its record parsed once already today: an error here should be seen
                        out.append((r.registry, r.registration_number, ja.card_of(r.registry, r.raw, j.loads(r.side), mods[r.registry])))
                        continue
                    side = err = None
                    try:
                        side = pa.side_of(r, mods[r.registry])
                        keys = pa.link_keys(side) if side else []
                    except Exception as e:  # counted below
                        side, keys, err = None, [], f"{type(e).__name__}: {e}"[:300]
                    out.append((r.registry, r.registration_number, r.rights, j.dumps(side) if side else None, keys, err))
                yield pd_.DataFrame(out, columns=["registry", "number", "card"] if want == "card" else ["registry", "number", "rights", "side", "keys", "error"])
        return run

    regs_sql = ", ".join(f"'{r}'" for r in ["isrctn", *MORE])
    src = spark.sql(f"""SELECT registry, registration_number, rights, raw, CAST(NULL AS STRING) ident, CAST(NULL AS STRING) spon
          FROM {RAW} WHERE registry IN ({regs_sql}) AND source_removed_at IS NULL
        UNION ALL SELECT registry, registration_number, rights, CAST(NULL AS STRING),
          get_json_object(raw, '$.protocolSection.identificationModule'), get_json_object(raw, '$.protocolSection.sponsorCollaboratorsModule')
          FROM {RAW} WHERE registry = 'nct' AND source_removed_at IS NULL""")
    ANY_SIDES = f"{SCHEMA}.{PREFIX}registry_pair_sides"
    PARSERS = {**MORE, "isrctn": "parse_isrctn", "nct": "ctgov_parse"}
    (src.repartition(200).mapInPandas(_on_workers(parser_files, PARSERS, "side"),
        "registry string, number string, rights string, side string, keys array<string>, error string")
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ANY_SIDES))
    read = spark.sql(f"SELECT registry, count(*) n, count_if(error IS NOT NULL) bad, first(error, true) example FROM {ANY_SIDES} GROUP BY 1").collect()
    if {e.registry for e in read} != {*PARSERS}:
        raise RuntimeError(f"PAIR_SIDES: read {sorted(e.registry for e in read)}, served {sorted(PARSERS)}")
    for e in read:
        print(f"sides {e.registry}: {e.n}, {e.bad} unreadable; e.g. {e.example}")
        if e.bad > max(5, 0.001 * e.n):
            raise RuntimeError(f"PAIR_SIDES: {e.registry} {e.bad} of {e.n} records unreadable")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {VERDICTS_ANY} (a STRING, b STRING, signature STRING, verdict STRING,
      confidence STRING, judge STRING, reason STRING, judged_at TIMESTAMP)
      COMMENT 'Model verdicts on held pairs of any two registries but ISRCTN-ClinicalTrials.gov (oxjob #3265, pair_judge_any.py)'""")
    # A pair the judge has read stays a candidate when a nearer title pushes it off the list; one the screen dropped doesn't.
    # what the judge has read or still has to: a pair the small model let through stays on the list until then
    READ = f"(SELECT a, b, max(verdict = 'same') same FROM {VERDICTS_ANY} WHERE judge NOT LIKE '% screen-%' OR verdict = 'maybe' GROUP BY 1, 2)"
    title_neighbors.write_english(spark, RAW, ANY_SIDES, TITLES_EN, list(MORE), SCREEN_MODEL)
    title_neighbors.refresh(spark, ANY_SIDES, TITLES_EN, VECTORS, NEIGHBORS, list(MORE), also=READ)
    near = [tuple(r) for r in spark.sql(f"SELECT a, b, score FROM {NEIGHBORS}").collect()]
    KEYS = f"{SCHEMA}.{PREFIX}trial_keys"   # the records that have a trial already
    known = {r.registration_id for r in spark.sql(f"SELECT registration_id FROM {KEYS} WHERE registry IN ({regs_sql})").collect()} \
        if spark.catalog.tableExists(KEYS) else set()
    more_sql = ", ".join(f"'{r}'" for r in MORE)
    kept = spark.sql(f"""WITH k AS (SELECT DISTINCT explode(keys) key FROM {ANY_SIDES} WHERE registry IN ({more_sql})),
          hit AS (SELECT DISTINCT s.registry, s.number FROM (SELECT registry, number, explode(keys) key FROM {ANY_SIDES}
                  WHERE registry IN ('nct', 'isrctn')) s JOIN k USING (key)
                  UNION SELECT split(x, ':', 2)[0], split(x, ':', 2)[1] FROM (SELECT explode(array(a, b)) x FROM
                    {NEIGHBORS}))
        SELECT s.registry, s.number, s.rights, s.side FROM {ANY_SIDES} s WHERE s.side IS NOT NULL
          AND (s.registry IN ({more_sql}) OR EXISTS (SELECT 1 FROM hit h WHERE h.registry = s.registry AND h.number = s.number))""").collect()
    sides = [json.loads(r.side) for r in kept]
    rights_any = {f"{r.registry}:{r.number}": r.rights for r in kept}
    print(f"sides that could pair: {len(sides)}")
    settled = [(f"isrctn:{r['isrctn']}", f"nct:{r['nct']}", r["decision"]) for r in final]
    key = lambda r: (r["a"], r["b"], r["signature"])  # noqa: E731
    candidates = pair_any.candidates(sides, near=near)
    print(f"candidate pairs: {len(candidates)}, {sum(r['evidence'] == 'similar title' for r in candidates)} by a near title alone")
    # verdicts by pair and signature; near titles the screen let through, still to review; those of them that share a number or an acronym
    stood, passed, shares, named, read_full = {}, set(), set(), set(), set()   # named: from the longer list
    asked_about = {key(r) for r in candidates}
    for v in spark.sql(f"""SELECT a, b, signature, max_by(struct(verdict, confidence, judge), struct(CASE WHEN judge LIKE '% screen-%' THEN 0
                             WHEN judge LIKE '%{pair_judge_any.FULL_ANY}%' THEN IF(confidence = 'high', 3, -1)
                             WHEN judge LIKE '%{pair_judge_any.SECOND}%' THEN 2 ELSE 1 END, judged_at)) v,
                             max(judge LIKE '%{pair_judge_any.FULL}') read_full,
                             max(reason <> '{last_look.NAMED}') through, max(reason = '{last_look.SHARES}') shares,
                             max(judge LIKE '%{last_look.VERSION}') named FROM {VERDICTS_ANY}
                           GROUP BY a, b, signature, verdict = 'maybe'""").toLocalIterator():
        # on one signature the full read's word stands over the second model's when it is sure (else it changes nothing), the second
        # model's over the judge's, and the judge's over the screen's, whenever given
        k = (v.a, v.b, v.signature)
        if v.read_full:
            read_full.add(k)
        if k in asked_about and v.v.verdict == "maybe":
            if v.through:   # one the longer list only named has still to pass the screen
                passed.add(k)
            if v.shares:
                shares.add(k)
            if v.named:
                named.add(k)
        elif k in asked_about and (" full-" not in v.v.judge or v.v.confidence == "high"):
            stood[k] = {"signature": v.signature, **v.v.asDict()}
    for k in [k for k in shares if " screen-" in stood.get(k, {"judge": ""})["judge"]]:
        del stood[k]   # turned down by the screen, but it shares a number or an acronym (last_look.py): still to review
    carded = set()   # the records whose card this run has written

    def write_cards(ids):
        want = sorted(set(ids) - carded)
        if want:   # joined on the table's own key, so only these records' raw text is read
            spark.createDataFrame([x.split(":", 1) for x in want], "registry string, number string").createOrReplaceTempView("pairs_any_want")
            (spark.sql(f"""SELECT r.registry, r.registration_number, r.raw, s.side FROM {RAW} r
                JOIN pairs_any_want w ON w.registry = r.registry AND w.number = r.registration_number
                JOIN {ANY_SIDES} s ON s.registry = r.registry AND s.number = r.registration_number""")
             .repartition(64).mapInPandas(_on_workers(parser_files, PARSERS, "card"), "registry string, number string, card string")
             .where("card IS NOT NULL").selectExpr("concat(registry, ':', number) id", "card")
             .write.mode("append" if carded else "overwrite").option("overwriteSchema", "false" if carded else "true").saveAsTable(CARDS))
            carded.update(want)

    def model_answers(rows, model, rubric):
        """{index in rows: the model's text} for the pairs it answered, each asked with both records' cards."""
        write_cards(x for r in rows for x in (r["a"], r["b"]))
        spark.createDataFrame([(i, r["a"], r["b"]) for i, r in enumerate(rows)], "i int, a string, b string").createOrReplaceTempView("pairs_any_ask")
        one, two = pair_judge_any.BETWEEN
        (spark.sql(f"SELECT p.i, a.card card_a, b.card card_b FROM pairs_any_ask p JOIN {CARDS} a ON a.id = p.a JOIN {CARDS} b ON b.id = p.b")
         .select("i", F.concat(F.lit(rubric + one), "card_a", F.lit(two), "card_b").alias("prompt"))
         .repartition(32).createOrReplaceTempView("pairs_any_prompts"))
        got = spark.sql(f"SELECT i, ai_query('{model}', prompt, failOnError => false) r FROM pairs_any_prompts").collect()
        return {a.i: a.r.result for a in got if a.r is not None and a.r.result}

    def keep(rows, verdicts, judge, stands=lambda v: True):
        """Saves one verdict per row index and adds those that stand to `stood`. No verdict (an error, an unreadable answer):
        the pair is asked again next run."""
        new = [{"a": rows[i]["a"], "b": rows[i]["b"], "signature": rows[i]["signature"], **v, "judge": judge, "judged_at": NOW}
               for i, v in sorted(verdicts.items())]
        if new:
            spark.createDataFrame(pd.DataFrame(new)).select("a", "b", "signature", "verdict", "confidence", "judge",
                                                            "reason", "judged_at").write.mode("append").saveAsTable(VERDICTS_ANY)
            stood.update({key(v): v for v in new if v["verdict"] != "maybe" and stands(v)})
        return len(new)

    def in_parts(rows, size):   # each part's answers are saved before the next is asked, so a failed run wastes little
        return (rows[i:i + size] for i in range(0, len(rows), size))

    def second(rows):
        """Has another model read the pairs the judge calls the same with medium confidence (pair_judge_any.second_opinion)."""
        global seconded
        medium = [r for r in rows if r["decision"] != "group" and not r["elsewhere"] and key(r) in stood
                  and (stood[key(r)]["verdict"], stood[key(r)]["confidence"]) == ("same", "medium")
                  and pair_judge_any.SECOND not in stood[key(r)]["judge"] and pair_judge_any.FULL_ANY not in stood[key(r)]["judge"]]
        medium = sorted(medium, key=lambda r: pair_any.STRENGTH[r["evidence"]])[:max(0, MAX_JUDGE - seconded)]
        for part in in_parts(medium, 2000):
            read = {i: pair_judge_any.parse_verdict(t) for i, t in model_answers(part, SECOND_MODEL, pair_judge_any.RUBRIC).items()}
            keep(part, {i: pair_judge_any.second_opinion(v) for i, v in read.items() if v is not None},
                 f"{MODEL} {pair_judge_any.RUBRIC_VERSION}{pair_judge_any.SECOND}{SECOND_MODEL}")
        seconded += len(medium)
        joined = sum(stood[key(r)]["confidence"] == "high" for r in medium)
        if medium:
            print(f"{dt.datetime.now():%H:%M} second model: {len(medium)} pairs of medium confidence read, {joined} confirmed")

    def review(rows, again=True):
        got = 0
        for part in in_parts(rows, 2000):
            read = {i: pair_judge_any.parse_verdict(t) for i, t in model_answers(part, MODEL, pair_judge_any.RUBRIC).items()}
            got += keep(part, {i: v for i, v in read.items() if v is not None}, f"{MODEL} {pair_judge_any.RUBRIC_VERSION}")
            second(part)
        # once more for the pairs that got no answer: a record's nearest titles should be judged in the same run
        missed = [r for r in rows if key(r) not in stood] if again else []
        return got + (review(missed, again=False) if missed else 0)

    def screen(rows):
        """Asks the small model which near titles are worth a review. A no is remembered as different, low (see
        pair_any.finish), a yes as 'maybe': no verdict, only not asked again."""
        for part in in_parts(rows, 10000):
            read = {i: pair_judge_any.parse_screen(t) for i, t in model_answers(part, SCREEN_MODEL, pair_judge_any.SCREEN).items()}
            keep(part, {i: {"verdict": "maybe" if yes else "different", "confidence": "low", "reason": "screen: yes" if yes else "screened out"}
                        for i, yes in read.items() if yes is not None}, f"{SCREEN_MODEL} {pair_judge_any.SCREEN_VERSION}")
            passed.update(key(part[i]) for i, yes in read.items() if yes)

    def standing():
        return pair_any.finish(candidates, {(r["a"], r["b"]): stood[key(r)] for r in candidates if key(r) in stood}, settled, known)

    def ask(rows, what):
        rows = sorted(rows, key=lambda r: r["a"] in known and r["b"] in known)   # a record without a trial first; else as given
        part = rows[:max(0, MAX_JUDGE - judged_any)]
        got = review(part)
        print(f"{dt.datetime.now():%H:%M} {what}: {len(rows)} to review, {len(part)} asked, {got} verdicts")
        return len(part)   # what the budget counts: calls, answered or not

    def rivals():
        """What keeps a confirmed pair waiting. Read first, and again after every turn, so neither a cap nor a run that fails can leave it unread for long."""
        global judged_any, screened
        for _ in range(3):   # reading a rival can confirm a pair, which can have rivals of its own
            left = pair_any.rivals_left(standing())
            fresh = [r for r in left if r["evidence"] == "similar title" and key(r) not in passed and not r["verdict"]][:max(0, MAX_SCREEN - screened)]
            screen(fresh)
            screened += len(fresh)
            asked = ask([r for r in left if r["evidence"] != "similar title" or key(r) in passed or r["verdict"]], "rivals by title of a confirmed pair")
            judged_any += asked
            if not fresh and not asked:
                break

    def look_again():
        """Every record that would start a trial gets one longer list of titles and shared numbers first (last_look.py)."""
        global candidates, judged_any, screened
        rows = standing()
        to_look = sorted(pair_any.starting(rows, sides, settled, pair_any.held_out(rows, settled, known, no_study)) - looked)[:max(0, MAX_SCREEN - screened)]
        if not to_look:
            return
        last_look.lists(spark, to_look, RAW, ANY_SIDES, VERDICTS_ANY, title_neighbors.DIMS, title_neighbors.BLOCKS)
        LISTS = f"{SCHEMA}.{PREFIX}registry_look_lists"
        spark.table("look_lists").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(LISTS)
        write_cards(to_look)
        (spark.sql(f"""SELECT c.id, concat(c.card, coalesce(concat('\nTitles in English: ', e.t), ''), '\n\nThe list\n', l.lines) text FROM {CARDS} c
              JOIN (SELECT id, array_join(transform(array_sort(collect_list(struct(n, line))), x -> concat(x.n, '. ', x.line)), '\n') lines FROM {LISTS} GROUP BY 1) l USING (id)
              LEFT JOIN (SELECT concat(registry, ':', number) id, max_by(concat_ws(' / ', brief, official), written_at) t FROM {TITLES_EN} GROUP BY 1) e USING (id)""")
         .select("id", F.concat(F.lit(last_look.PROMPT), "text").alias("prompt")).repartition(32).createOrReplaceTempView("look_prompts"))
        got = {r.id: r.r.result for r in spark.sql(f"SELECT id, ai_query('{SCREEN_MODEL}', prompt, failOnError => false) r FROM look_prompts").collect() if r.r is not None}
        listed = collections.defaultdict(dict)
        for r in spark.sql(f"SELECT id, n, o, score, extra FROM {LISTS}").collect():
            listed[r.id][r.n] = r
        answers = {x: last_look.picks(t, len(listed[x])) for x, t in got.items()}
        hits = [listed[x][n] for x, ns in answers.items() for n in ns or [] if n in listed[x]]
        screened += len(to_look)
        # the pairs it names join the near titles, then the judge's queue: a shared number first, then the nearest
        add = sorted({r.o for r in hits} - set(rights_any))
        if add:
            spark.createDataFrame([x.split(":", 1) for x in add], "registry string, number string").createOrReplaceTempView("look_add")
            for r in spark.sql(f"SELECT s.registry, s.number, s.rights, s.side FROM {ANY_SIDES} s JOIN look_add USING (registry, number) WHERE s.side IS NOT NULL").collect():
                sides.append(json.loads(r.side))
                rights_any[f"{r.registry}:{r.number}"] = r.rights
        pairs = {}
        for r in hits:
            p = tuple(sorted((r.id, r.o)))
            pairs[p] = (pairs.get(p, (False,))[0] or r.extra, r.score or 0)
        listed_already = {(a, b) for a, b, _ in near}
        near.extend((*p, s) for p, (_, s) in pairs.items() if p not in listed_already)
        if pairs:
            candidates = pair_any.candidates(sides, near=near)
        for why, part in ((last_look.NAMED, [r for r in candidates if pairs.get((r["a"], r["b"]), (None,))[0] is False]),
                          (last_look.SHARES, [r for r in candidates if pairs.get((r["a"], r["b"]), (None,))[0]])):
            keep(part, {i: {"verdict": "maybe", "confidence": "low", "reason": why} for i in range(len(part))}, f"{SCREEN_MODEL} {last_look.VERSION}")
            named.update(map(key, part))
            for k in map(key, part if why == last_look.SHARES else []):   # straight to the judge, whatever the pair screen said of it
                passed.add(k)
                shares.add(k)
                if " screen-" in stood.get(k, {"judge": ""})["judge"]:
                    del stood[k]
        answered = [x for x, ns in answers.items() if ns is not None] + [x for x in to_look if x not in listed and x in carded]
        if answered:   # after the names are saved: a record is looked at once
            spark.createDataFrame([x.split(":", 1) for x in answered], "registry string, number string").createOrReplaceTempView("look_done")
            spark.sql(f"INSERT INTO {LOOKS} SELECT registry, number, {title_neighbors.TITLE_HASH}, current_timestamp() FROM {ANY_SIDES} JOIN look_done USING (registry, number)")
            looked.update(answered)
        print(f"{dt.datetime.now():%H:%M} last look: {len(to_look)} records, {len(answered)} answered, {sum(bool(v) for v in answers.values())} with a name, {len(pairs)} pairs")

    def first_new(rows):
        """In the first round, only the pairs of a record that has no trial yet: what waits for a review gets it before the sweep for
        duplicates among trials already minted takes the night's budget (#3265: on 15-16 Dec that sweep took 344 of 365 calls)."""
        return [r for r in rows if not new_first or r["a"] not in known or r["b"] not in known]

    def full_read():
        """The doubtful answers that leave a record waiting for good are read once more, with both records whole and the doubt
        named (pair_judge_any.full_prompt), once per signature. Only a sure answer the other model family also gives, reading the
        two records on its own, stands, over every other reader's (pair_judge_any.confirm_full); any other changes nothing. A "same" of medium confidence is read in full only after the second model has read it. In parts of 500,
        each saved before the next is asked: the prompts are long."""
        global judged_full
        todo = [r for r in pair_any.unsettled(standing(), known) if key(r) not in read_full
                and not ((r["verdict"], r["confidence"]) == ("same", "medium") and pair_judge_any.SECOND not in stood.get(key(r), {"judge": ""})["judge"])]
        said_all, start = collections.Counter(), 0
        while start < len(todo) and judged_full < MAX_FULL:
            part, start = todo[start:start + 500], start + 500
            spark.createDataFrame([(r["a"], r["b"], r["signature"]) for r in part], "a string, b string, signature string").createOrReplaceTempView("full_want")
            said = {}   # the judge's own answer and the second model's reason line, on the signature as it stands
            for v in spark.sql(f"""SELECT v.a, v.b, max_by(struct(v.verdict, v.confidence, v.reason), v.judged_at) FILTER (WHERE v.verdict <> 'maybe'
                                     AND v.judge NOT LIKE '% screen-%' AND v.judge NOT LIKE '%{pair_judge_any.SECOND}%' AND v.judge NOT LIKE '%{pair_judge_any.FULL_ANY}%') judge_said,
                                     max_by(v.reason, v.judged_at) FILTER (WHERE v.judge LIKE '%{pair_judge_any.SECOND}%') second_said
                                   FROM {VERDICTS_ANY} v JOIN full_want w ON w.a = v.a AND w.b = v.b AND w.signature = v.signature GROUP BY 1, 2""").collect():
                said[(v.a, v.b)] = v
            ids = sorted({x for r in part for x in (r["a"], r["b"])})
            spark.createDataFrame([x.split(":", 1) for x in ids], "registry string, number string").createOrReplaceTempView("full_ids")
            raws = {f"{r.registry}:{r.registration_number}": r.raw for r in spark.sql(f"""SELECT r.registry, r.registration_number,
                  CASE WHEN r.registry = 'nct' THEN coalesce(get_json_object(r.raw, '$.protocolSection'), r.raw) ELSE r.raw END raw
                FROM {RAW} r JOIN full_ids i ON i.registry = r.registry AND i.number = r.registration_number
                WHERE r.source_removed_at IS NULL AND r.raw IS NOT NULL""").collect()}
            prompts = []
            for i, r in enumerate(part):
                s = said.get((r["a"], r["b"]))
                first = s.judge_said if s is not None else None
                if first is None or r["a"] not in raws or r["b"] not in raws:
                    continue   # no judge's answer on this signature, or a record gone: not read, and not counted
                if judged_full + len(prompts) >= MAX_FULL:
                    break
                doubt = pair_judge_any.doubt_of((first.verdict, first.confidence, first.reason), s.second_said)
                prompts.append((i, pair_judge_any.full_prompt(r["a"].split(":", 1)[0], raws[r["a"]], r["b"].split(":", 1)[0], raws[r["b"]], doubt)))
            judged_full += len(prompts)   # what the budget counts: pairs sent, answered or not
            if not prompts:
                continue
            spark.createDataFrame(prompts, "i int, prompt string").repartition(32).createOrReplaceTempView("full_prompts")
            answered = {a.i: a.r.result for a in spark.sql(f"SELECT i, ai_query('{MODEL}', prompt, failOnError => false) r FROM full_prompts").collect()
                        if a.r is not None and a.r.result}
            # an answer that can't be read is kept as unsure, so the pair isn't sent again every night; an error is asked again
            got = {i: pair_judge_any.parse_verdict(t) or {"verdict": "unsure", "confidence": "low", "reason": "full read: no readable answer"}
                   for i, t in answered.items()}
            # a sure answer is read once more by the other model family, on its own; without its answer the pair is asked again next run
            sure = [i for i, v in got.items() if v["confidence"] == "high"]
            if sure:
                spark.createDataFrame([(i, pair_judge_any.full_prompt_alone(part[i]["a"].split(":", 1)[0], raws[part[i]["a"]],
                                                                            part[i]["b"].split(":", 1)[0], raws[part[i]["b"]])) for i in sure],
                                      "i int, prompt string").repartition(32).createOrReplaceTempView("full_prompts_other")
                other = {a.i: pair_judge_any.parse_verdict(a.r.result) for a in spark.sql(
                    f"SELECT i, ai_query('{SECOND_MODEL}', prompt, failOnError => false) r FROM full_prompts_other").collect()
                    if a.r is not None and a.r.result}
                for i in sure:
                    if other.get(i) is None:
                        del got[i]
                    else:
                        got[i] = pair_judge_any.confirm_full(got[i], other[i])
            keep(part, got, f"{MODEL} {pair_judge_any.RUBRIC_VERSION}{pair_judge_any.FULL}", stands=lambda v: v["confidence"] == "high")
            read_full.update(key(part[i]) for i in got)
            said_all.update((v["verdict"], v["confidence"]) for v in got.values())
            print(f"{dt.datetime.now():%H:%M} full read: {len(todo)} doubtful, {len(prompts)} of {len(part)} read, {len(got)} answers")
        if said_all:
            print(f"full read, answers: {dict(said_all)}")

    def near_titles():
        """One register after the other and each record's nearest first, for the screen and the review alike, because most records need no second question."""
        global judged_any, screened
        for r in candidates:   # named from the list and turned down as a pair: at this score the small model's no isn't safe enough
            if r["near"] >= pair_any.SAME_WORDS and key(r) in named and " screen-" in stood.get(key(r), {"judge": ""})["judge"]:
                del stood[key(r)]
                passed.add(key(r))
        judged_any += ask([r for r in first_new(pair_any.to_review(standing(), settled)) if key(r) in shares], "pairs that share a number or an acronym")
        rivals()
        for register in range(len(pair_any.ANCHORS) + 1):
            for turn in range(3):
                open_rows = [r for r in first_new(pair_any.to_review(standing(), settled))
                             if r["evidence"] == "similar title" and pair_any.towards(r) == register]
                if not open_rows:
                    break
                now = open_rows if turn == 2 else pair_any.nearest(open_rows)
                fresh = [r for r in now if key(r) not in passed and not r["straight"]][:max(0, MAX_SCREEN - screened)]
                screen(fresh)
                screened += len(fresh)
                worth = [r for r in now if key(r) in passed or r["straight"]]
                print(f"{dt.datetime.now():%H:%M} near titles, register {register}, turn {turn}: {len(open_rows)} open, {len(fresh)} screened, {len(worth)} worth a review")
                judged_any += ask(worth if turn == 2 else pair_any.nearest(worth), "near titles")
                rivals()

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOOKS} (registry STRING, number STRING, title_hash STRING, looked_at TIMESTAMP)
        COMMENT 'National trial registrations that had their last look before starting a trial (oxjob #3265, last_look.py)'""")
    looked = {f"{r.registry}:{r.number}" for r in spark.sql(f"""SELECT DISTINCT l.registry, l.number FROM {LOOKS} l
        JOIN (SELECT registry, number, {title_neighbors.TITLE_HASH} title_hash FROM {ANY_SIDES} WHERE side IS NOT NULL) s USING (registry, number, title_hash)""").collect()}
    # ClinicalTrials.gov's expanded-access records get no trial (render_ctgov.render)
    no_study = {f"nct:{r.n}" for r in spark.sql(f"""SELECT registration_number n FROM {RAW} WHERE registry = 'nct'
        AND get_json_object(raw, '$.protocolSection.designModule.studyType') = 'EXPANDED_ACCESS'""").collect()}
    judged_any = screened = judged_full = 0
    new_first = True
    second(candidates)   # medium verdicts of earlier runs that no second model has read
    rivals()
    # Evidence by number, code or the same title first, then near titles
    judged_any += ask(pair_any.to_review(standing(), settled, "same title"), "numbers, codes, same titles")
    rivals()
    for new_first in (True, False):   # the second look is for the records the first round's reviews have cleared, and the rest
        look_again()
        near_titles()
        if new_first:
            full_read()   # before the second round, which reads the rivals of what it confirms
    final_any = standing()
    waiting = {key(r) for r in pair_any.to_review(final_any, settled)}
    left_open, held_out = len(waiting), pair_any.held_out(final_any, settled, known, no_study)
    unlooked = pair_any.starting(final_any, sides, settled, held_out) - looked - known
    printed = pair_any.printed_elsewhere(final_any, sides, settled) - set(held_out) - known
    print(f"records that still wait for a last look: {len(unlooked)}; that print a number of a trial they aren't grouped with: {len(printed)}")
    left_out = sorted(unlooked | printed)
    # A near title isn't evidence enough to write down before a review has looked at it, unless a record waits for it.
    any_rows = [r for r in final_any if not r["evidence"].startswith("similar title") or key(r) in waiting
                or (r["verdict"], r["confidence"]) not in ((None, None), ("different", "low"))]
    for r in any_rows:
        out += both_ways(r["a"], r["b"], rights_any, held_out, pair_any.RULE_VERSION, r)

# COMMAND ----------

groups = sum(1 for r in final if r["decision"] == "group")
print(f"pairs: {groups} group, {len(final) - groups} held (ISRCTN with ClinicalTrials.gov); all: "
      f"{pd.Series([o['registry'] + '-' + o['partner_registry'] + ' ' + o['decision'] for o in out if o['registry'] < o['partner_registry']]).value_counts().to_dict()}")

if spark.catalog.tableExists(PAIRS):
    now = pd.Series([(o["registry"], o["partner_registry"]) for o in out if o["decision"] == "group"]).value_counts().to_dict()
    for p in spark.sql(f"SELECT registry, partner_registry, count(*) n FROM {PAIRS} WHERE decision = 'group' GROUP BY 1, 2").collect():
        got = now.get((p.registry, p.partner_registry), 0)
        if got < DROP_FUSE * p.n and p.n - got > (0 if {p.registry, p.partner_registry} == set(pair_any.ANCHORS) else 20):
            raise RuntimeError(f"PAIRS_DROP_FUSE: {got} grouped {p.registry}-{p.partner_registry} pairs against {p.n} last run "
                               "(more than 5% fewer); nothing published. Check bronze and the rule before re-running.")
(spark.createDataFrame(out, PAIR_SCHEMA)
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PAIRS))
spark.sql(f"COMMENT ON TABLE {PAIRS} IS 'Pairs of registrations of different registries, one row per pair in each "
          f"direction; decision group, hold (apart) or candidate (undecided, keeps nothing apart); held_out: why this "
          f"registration gets no trial of its own yet (oxjob #3265, {pair_rule.RULE_VERSION}, {pair_any.RULE_VERSION})'")
if MORE:
    # Written last: the records these pairs cover. The ids stage gives a new record of a third registry no trial until it
    # is in here, so a night whose pairs fail, a title that got no vector or a record that had no last look or prints
    # a number of a trial it isn't grouped with can't mint a second trial for one we hold.
    spark.createDataFrame([(x,) for x in left_out], "id string").createOrReplaceTempView("pairs_any_left_out")
    spark.sql(f"""CREATE OR REPLACE TABLE {SEEN}
      COMMENT 'The registrations registry_pairs covers; one that is missing gets no trial of its own (oxjob #3265, trial_ids.py)' AS
      SELECT s.registry, s.number registration_number FROM {ANY_SIDES} s
      LEFT ANTI JOIN titles_left t ON t.registry = s.registry AND t.number = s.number
      LEFT ANTI JOIN pairs_any_left_out l ON l.id = concat(s.registry, ':', s.number) WHERE s.side IS NOT NULL""")
dbutils.notebook.exit(json.dumps({"groups": groups, "held": len(final) - groups, "judged": len(todo),
                                  "other_groups": sum(1 for r in any_rows if r["decision"] == "group"),
                                  "other_held": sum(1 for r in any_rows if r["decision"] == "hold"),
                                  "other_candidates": sum(1 for r in any_rows if r["decision"] == "candidate"),
                                  "other_judged": judged_any, "other_full": judged_full, "other_second": seconded, "other_screened": screened, "other_unreviewed": left_open,
                                  "held_out": pd.Series([x.split(":")[0] for x in held_out]).value_counts().to_dict()}))
