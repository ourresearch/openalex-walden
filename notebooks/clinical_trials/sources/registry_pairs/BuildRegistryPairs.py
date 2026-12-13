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
# MAGIC with `pair_judge_any.py`; its verdicts are in `registry_pair_verdicts_any`. With only ISRCTN and ClinicalTrials.gov
# MAGIC served, that part does nothing.
# MAGIC
# MAGIC Writes `registry_pairs` (one row per pair in each direction) and appends new verdicts to
# MAGIC `registry_pair_verdicts` (seeded from the 10 Dec 2026 review). Refuses to publish when the grouped pairs of any two
# MAGIC registries fall more than 5% below the last run's.

# COMMAND ----------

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
import load_rules  # noqa: E402
import pair_any  # noqa: E402
import pair_judge  # noqa: E402
import pair_judge_any  # noqa: E402
import pair_rule  # noqa: E402
import silver  # noqa: E402
import title_neighbors  # noqa: E402

dbutils.widgets.text("schema", "openalex.clinical_trials", "catalog.schema")
dbutils.widgets.text("table_prefix", "", "'' in production; 'dev_' (or dev<job>_) writes dev_registry_pairs etc.")
dbutils.widgets.text("max_judge", "200", "most held pairs the model reviews in one run")
dbutils.widgets.text("model", "databricks-claude-opus-5-5", "serving endpoint (the gate ran on this model)")
dbutils.widgets.text("max_screen", "20000", "most near-title pairs the small model screens in one run")
dbutils.widgets.text("screen_model", "databricks-claude-haiku-5-5", "serving endpoint of the screen (measured on this model)")
dbutils.widgets.text("serve_also", "", "dev only: registries paired in this run beyond those sources.csv serves")
SCHEMA = dbutils.widgets.get("schema")
PREFIX = dbutils.widgets.get("table_prefix")
MAX_JUDGE = int(dbutils.widgets.get("max_judge"))
MODEL = dbutils.widgets.get("model")
MAX_SCREEN = int(dbutils.widgets.get("max_screen"))
SCREEN_MODEL = dbutils.widgets.get("screen_model")
assert PREFIX == "" or PREFIX.startswith("dev"), PREFIX
SERVE_ALSO = {x.strip() for x in dbutils.widgets.get("serve_also").split(",") if x.strip()}
if SERVE_ALSO and not PREFIX:   # prod pairs only what sources.csv serves
    raise ValueError("serve_also is for dev runs (table_prefix set) only")
SOURCES = [s for s in load_rules.read_sources(os.path.join(ROOT, "ingest", "sources.csv"))
           if s["enabled"] and (s["served"] or s["registry"] in SERVE_ALSO)]
MORE = {s["registry"]: s["parser"] for s in SOURCES if s["registry"] not in ("nct", "isrctn")}   # decided by pair_any
RAW = f"{SCHEMA}.{PREFIX if MORE else ''}clinical_trials_raw"   # a dev run of a new registry reads dev bronze
PAIRS = f"{SCHEMA}.{PREFIX}registry_pairs"
VERDICTS = f"{SCHEMA}.{PREFIX}registry_pair_verdicts"
VERDICTS_ANY = f"{SCHEMA}.{PREFIX}registry_pair_verdicts_any"
NEIGHBORS = f"{SCHEMA}.{PREFIX}registry_title_neighbors"
VECTORS = f"{SCHEMA}.{PREFIX}registry_title_vectors"
CARDS = f"{SCHEMA}.{PREFIX}registry_pair_cards"
SEEN = f"{SCHEMA}.{PREFIX}registry_pairs_seen"
DROP_FUSE = 0.95
NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

# Module texts for the workers (they can't see this folder): written to a temp dir there and imported.
FILES = {**silver.parser_bundle(os.path.join(ROOT, "trial_build", "lib"), {"parse_isrctn"}),
         "pair_rule.py": open(os.path.join(HERE, "pair_rule.py"), encoding="utf-8").read()}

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
                    "confidence": judged["confidence"] if judged else None, "held_out": None})

# COMMAND ----------

# Every other pair of served registries (pair_any.py). Sides come from each registry's own parser; ClinicalTrials.gov's
# from two modules of its record, kept only when it shares a number, an EU trial number, a protocol code or a title with
# one of the others, or their titles mean nearly the same.
any_rows, judged_any, screened, left_open, held_out = [], 0, 0, 0, {}
if MORE:
    parser_files = {**silver.parser_bundle(os.path.join(ROOT, "trial_build", "lib"), set(MORE.values()) | {"parse_isrctn", "ctgov_parse"}),
                    **{n: open(os.path.join(HERE, n), encoding="utf-8").read() for n in ("pair_rule.py", "pair_any.py", "pair_judge.py", "pair_judge_any.py")},
                    "trial_groups.py": open(os.path.join(ROOT, "trial_build", "lib", "trial_groups.py"), encoding="utf-8").read()}

    def _on_workers(files, parsers, want):
        """want 'side': a record's pair side and join keys. want 'card': what the model reviews are shown of it."""
        def run(batches):
            import hashlib, importlib, json as j, os as o, sys as s, tempfile
            import pandas as pd_
            folder = o.path.join(tempfile.gettempdir(), "any_" + hashlib.sha256("".join(k + v for k, v in sorted(files.items())).encode()).hexdigest()[:12])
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
            pa, ja = importlib.import_module("pair_any"), importlib.import_module("pair_judge_any")
            mods = {reg: importlib.import_module(name) for reg, name in parsers.items()}

            def make_side(r):
                if r.registry == "nct":
                    side = pa.nct_side(r.registration_number, r.ident, r.spon)
                else:
                    study, rec, sl = mods[r.registry].parse(r.raw)
                    side = (None if rec is None else pa.isrctn_side(rec, sl) if r.registry == "isrctn"
                            else mods[r.registry].side(study))
                return (r.registry, r.registration_number, r.rights, j.dumps(side) if side else None,
                        pa.link_keys(side) if side else [], None)

            def make_card(r):
                study, rec, _ = mods[r.registry].parse(r.raw)
                national = r.registry not in ("nct", "isrctn") and bool(study.get("national"))
                return (f"{r.registry}:{r.registration_number}", None if rec is None else ja.card(
                    rec, j.loads(r.side), rec["primary_registration"]["source"]["display_name"], national=national))
            for b in batches:
                out = []
                for r in b.itertuples(index=False):
                    if want == "card":   # its record parsed once already today: an error here should be seen
                        out.append(make_card(r))
                        continue
                    try:
                        out.append(make_side(r))
                    except Exception as e:  # counted below
                        out.append((r.registry, r.registration_number, r.rights, None, [], f"{type(e).__name__}: {e}"[:300]))
                yield pd_.DataFrame(out, columns=["id", "card"] if want == "card" else ["registry", "number", "rights", "side", "keys", "error"])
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
    title_neighbors.refresh(spark, ANY_SIDES, VECTORS, NEIGHBORS, list(MORE))
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {VERDICTS_ANY} (a STRING, b STRING, signature STRING, verdict STRING,
      confidence STRING, judge STRING, reason STRING, judged_at TIMESTAMP)
      COMMENT 'Model verdicts on held pairs of any two registries but ISRCTN-ClinicalTrials.gov (oxjob #3265, pair_judge_any.py)'""")
    # A pair the judge has read stays a candidate when a nearer title pushes it off the list; one the screen dropped doesn't.
    READ = f"(SELECT DISTINCT a, b FROM {VERDICTS_ANY} WHERE judge NOT LIKE '%{pair_judge_any.SCREEN_VERSION}')"
    near = [tuple(r) for r in spark.sql(f"""SELECT a, b, max(score) score FROM (SELECT a, b, score FROM {NEIGHBORS}
                                            UNION ALL SELECT a, b, 0 FROM {READ}) GROUP BY 1, 2""").collect()]
    KEYS = f"{SCHEMA}.{PREFIX}trial_keys"   # the records that have a trial already
    known = {r.registration_id for r in spark.sql(f"SELECT registration_id FROM {KEYS} WHERE registry IN ({regs_sql})").collect()} \
        if spark.catalog.tableExists(KEYS) else set()
    more_sql = ", ".join(f"'{r}'" for r in MORE)
    kept = spark.sql(f"""WITH k AS (SELECT DISTINCT explode(keys) key FROM {ANY_SIDES} WHERE registry IN ({more_sql})),
          hit AS (SELECT DISTINCT s.registry, s.number FROM (SELECT registry, number, explode(keys) key FROM {ANY_SIDES}
                  WHERE registry IN ('nct', 'isrctn')) s JOIN k USING (key)
                  UNION SELECT split(x, ':', 2)[0], split(x, ':', 2)[1] FROM (SELECT explode(array(a, b)) x FROM
                    (SELECT a, b FROM {NEIGHBORS} UNION SELECT a, b FROM {READ})))
        SELECT s.registry, s.number, s.rights, s.side FROM {ANY_SIDES} s WHERE s.side IS NOT NULL
          AND (s.registry IN ({more_sql}) OR EXISTS (SELECT 1 FROM hit h WHERE h.registry = s.registry AND h.number = s.number))""").collect()
    sides = [json.loads(r.side) for r in kept]
    rights_any = {f"{r.registry}:{r.number}": r.rights for r in kept}
    print(f"sides that could pair: {len(sides)}")
    settled = [(f"isrctn:{r['isrctn']}", f"nct:{r['nct']}", r["decision"]) for r in final]
    stood, passed = {}, set()   # verdicts by pair and signature; near titles the screen let through, still to review
    for v in spark.table(VERDICTS_ANY).orderBy("judged_at").collect():   # the latest verdict on a signature wins
        if v.verdict == "maybe":
            passed.add((v.a, v.b, v.signature))
        else:
            stood[(v.a, v.b, v.signature)] = v.asDict()
    key = lambda r: (r["a"], r["b"], r["signature"])  # noqa: E731
    candidates = pair_any.candidates(sides, near=near)
    print(f"candidate pairs: {len(candidates)}, {sum(r['evidence'] == 'similar title' for r in candidates)} by a near title alone")

    def model_answers(rows, model, rubric):
        """{index in rows: the model's text} for the pairs it answered, each asked with both records' cards."""
        ids = spark.createDataFrame([(x,) for x in sorted({x for r in rows for x in (r["a"], r["b"])})], "id string")
        ids.createOrReplaceTempView("pairs_any_want")
        (spark.sql(f"""SELECT r.registry, r.registration_number, r.raw, s.side FROM {RAW} r
            JOIN pairs_any_want w ON w.id = concat(r.registry, ':', r.registration_number)
            JOIN {ANY_SIDES} s ON s.registry = r.registry AND s.number = r.registration_number""")
         .repartition(64).mapInPandas(_on_workers(parser_files, PARSERS, "card"), "id string, card string")
         .where("card IS NOT NULL").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(CARDS))
        spark.createDataFrame([(i, r["a"], r["b"]) for i, r in enumerate(rows)], "i int, a string, b string").createOrReplaceTempView("pairs_any_ask")
        one, two = pair_judge_any.BETWEEN
        (spark.sql(f"SELECT p.i, a.card card_a, b.card card_b FROM pairs_any_ask p JOIN {CARDS} a ON a.id = p.a JOIN {CARDS} b ON b.id = p.b")
         .select("i", F.concat(F.lit(rubric + one), "card_a", F.lit(two), "card_b").alias("prompt"))
         .repartition(32).createOrReplaceTempView("pairs_any_prompts"))
        got = spark.sql(f"SELECT i, ai_query('{model}', prompt, failOnError => false) r FROM pairs_any_prompts").collect()
        return {a.i: a.r.result for a in got if a.r is not None and a.r.result}

    def keep(rows, verdicts, judge):
        """Saves one verdict per row index and adds it to `stood`. No verdict (an error, an unreadable answer): the
        pair is asked again next run."""
        new = [{"a": rows[i]["a"], "b": rows[i]["b"], "signature": rows[i]["signature"], **v, "judge": judge, "judged_at": NOW}
               for i, v in sorted(verdicts.items())]
        if new:
            spark.createDataFrame(pd.DataFrame(new)).select("a", "b", "signature", "verdict", "confidence", "judge",
                                                            "reason", "judged_at").write.mode("append").saveAsTable(VERDICTS_ANY)
            stood.update({key(v): v for v in new if v["verdict"] != "maybe"})
        return len(new)

    def in_parts(rows, size):   # each part's answers are saved before the next is asked, so a failed run wastes little
        return (rows[i:i + size] for i in range(0, len(rows), size))

    def review(rows, again=True):
        got = 0
        for part in in_parts(rows, 2000):
            read = {i: pair_judge_any.parse_verdict(t) for i, t in model_answers(part, MODEL, pair_judge_any.RUBRIC).items()}
            got += keep(part, {i: v for i, v in read.items() if v is not None}, f"{MODEL} {pair_judge_any.RUBRIC_VERSION}")
        # once more for the pairs that got no answer: a record's nearest titles should be judged in the same run
        missed = [r for r in rows if key(r) not in stood] if again else []
        return got + (review(missed, again=False) if missed else 0)

    def screen(rows):
        """Asks the small model which near titles are worth a review. A no is remembered as different, low (see
        pair_any.finish), a yes as 'maybe': no verdict, only not asked again."""
        for part in in_parts(rows, 40000):
            read = {i: pair_judge_any.parse_screen(t) for i, t in model_answers(part, SCREEN_MODEL, pair_judge_any.SCREEN).items()}
            keep(part, {i: {"verdict": "maybe" if yes else "different", "confidence": "low", "reason": "screen: yes" if yes else "screened out"}
                        for i, yes in read.items() if yes is not None}, f"{SCREEN_MODEL} {pair_judge_any.SCREEN_VERSION}")
            passed.update(key(part[i]) for i, yes in read.items() if yes)

    def standing():
        return pair_any.finish(candidates, {(r["a"], r["b"]): stood[key(r)] for r in candidates if key(r) in stood}, settled, known)

    def ask(rows, what):
        part = rows[:max(0, MAX_JUDGE - judged_any)]
        got = review(part)
        print(f"{dt.datetime.now():%H:%M} {what}: {len(rows)} to review, {len(part)} asked, {got} verdicts")
        return len(part)   # what the budget counts: calls, answered or not
    # Evidence by number, code or the same title first. Then near titles, one register after the other and each record's
    # nearest first, because most records need no second question.
    judged_any = ask(pair_any.to_review(standing(), settled, "same title"), "numbers, codes, same titles")
    screened = 0
    for register in range(len(pair_any.ANCHORS) + 1):
        for turn in range(3):
            open_rows = [r for r in pair_any.to_review(standing(), settled)
                         if r["evidence"] == "similar title" and pair_any.towards(r) == register]
            fresh = [r for r in open_rows if key(r) not in passed][:max(0, MAX_SCREEN - screened)]
            screen(fresh)
            screened += len(fresh)
            worth = [r for r in open_rows if key(r) in passed]
            print(f"near titles, register {register}, turn {turn}: {len(open_rows)} open, {len(fresh)} screened, {len(worth)} worth a review")
            asked = ask(worth if turn == 2 else pair_any.nearest(worth), "near titles")
            judged_any += asked
            if not asked:
                break
    final_any = standing()
    waiting = {key(r) for r in pair_any.to_review(final_any, settled)}
    left_open, held_out = len(waiting), pair_any.held_out(final_any, settled, known)
    # A near title isn't evidence enough to write down before a review has looked at it, unless a record waits for it.
    any_rows = [r for r in final_any if not r["evidence"].startswith("similar title") or key(r) in waiting
                or (r["verdict"], r["confidence"]) not in ((None, None), ("different", "low"))]
    for r in any_rows:
        a, b = r["a"].split(":", 1), r["b"].split(":", 1)
        for x, y, xid, yid in ((a, b, r["a"], r["b"]), (b, a, r["b"], r["a"])):
            out.append({"registry": x[0], "registration_number": x[1], "partner_registry": y[0], "partner_number": y[1],
                        "decision": r["decision"], "evidence": r["evidence"], "partner_rights": rights_any.get(yid),
                        "rule_version": pair_any.RULE_VERSION, "decided_at": NOW, "judge": r["judge"],
                        "hold_reason": r["hold_reason"], "verdict": r["verdict"], "confidence": r["confidence"],
                        "held_out": held_out.get(xid)})

# COMMAND ----------

groups = sum(1 for r in final if r["decision"] == "group")
print(f"pairs: {groups} group, {len(final) - groups} held (ISRCTN with ClinicalTrials.gov); all: "
      f"{pd.Series([o['registry'] + '-' + o['partner_registry'] + ' ' + o['decision'] for o in out if o['registry'] < o['partner_registry']]).value_counts().to_dict()}")

if spark.catalog.tableExists(PAIRS):
    now = pd.Series([(o["registry"], o["partner_registry"]) for o in out if o["decision"] == "group"]).value_counts().to_dict()
    for p in spark.sql(f"SELECT registry, partner_registry, count(*) n FROM {PAIRS} WHERE decision = 'group' GROUP BY 1, 2").collect():
        got = now.get((p.registry, p.partner_registry), 0)
        if got < DROP_FUSE * p.n and p.n - got > (0 if p.registry in ("isrctn", "nct") and p.partner_registry in ("isrctn", "nct") else 20):
            raise RuntimeError(f"PAIRS_DROP_FUSE: {got} grouped {p.registry}-{p.partner_registry} pairs against {p.n} last run "
                               "(more than 5% fewer); nothing published. Check bronze and the rule before re-running.")
(spark.createDataFrame(out, "registry string, registration_number string, partner_registry string, "
                      "partner_number string, decision string, evidence string, partner_rights string, rule_version "
                      "string, decided_at timestamp, judge string, hold_reason string, verdict string, confidence string, held_out string")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PAIRS))
spark.sql(f"COMMENT ON TABLE {PAIRS} IS 'Pairs of registrations of different registries, one row per pair in each "
          f"direction; decision group, hold (apart) or candidate (undecided, keeps nothing apart); held_out: why this "
          f"registration gets no trial of its own yet (oxjob #3265, {pair_rule.RULE_VERSION}, {pair_any.RULE_VERSION})'")
if MORE:
    # Written last: the records these pairs cover. The ids stage gives a new record of a third registry no trial until it
    # is in here, so a night whose pairs fail, or a title that got no vector, can't mint a second trial for one we hold.
    spark.sql(f"""CREATE OR REPLACE TABLE {SEEN}
      COMMENT 'The registrations registry_pairs covers; one that is missing gets no trial of its own (oxjob #3265, trial_ids.py)' AS
      SELECT s.registry, s.number registration_number FROM {ANY_SIDES} s
      LEFT ANTI JOIN (SELECT DISTINCT t.registry, t.number FROM neighbor_texts t LEFT ANTI JOIN {VECTORS} v ON v.text_hash = t.text_hash) m
        ON m.registry = s.registry AND m.number = s.number WHERE s.side IS NOT NULL""")
dbutils.notebook.exit(json.dumps({"groups": groups, "held": len(final) - groups, "judged": len(todo),
                                  "other_groups": sum(1 for r in any_rows if r["decision"] == "group"),
                                  "other_held": sum(1 for r in any_rows if r["decision"] == "hold"),
                                  "other_candidates": sum(1 for r in any_rows if r["decision"] == "candidate"),
                                  "other_judged": judged_any, "other_screened": screened, "other_unreviewed": left_open,
                                  "held_out": pd.Series([x.split(":")[0] for x in held_out]).value_counts().to_dict()}))
