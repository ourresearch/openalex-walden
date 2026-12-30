# Databricks notebook source
# MAGIC %md
# MAGIC # Clean the abstracts_backfill legacy table (oxjob #807)
# MAGIC
# MAGIC `CreateWorksBase` falls back to `openalex.abstracts.abstracts_backfill` (priority 997)
# MAGIC whenever no provenance supplies an abstract. **104.9M works** currently publish their
# MAGIC abstract from that table, and **3.79M of them are corrupted** (2.79M HTML entities,
# MAGIC 1.10M HTML/JATS tags, 103K mojibake — measured 2026-08-18).
# MAGIC
# MAGIC That table is a static legacy snapshot with no producer in this repo, so **no pipeline
# MAGIC refresh ever cleans it** — the #807 at-ingest cleaner and the Silver reparse both miss it
# MAGIC entirely. This notebook closes that gap.
# MAGIC
# MAGIC **Approach — a repair OVERLAY, not an in-place rewrite.** We build a small
# MAGIC `abstracts_backfill_repair` table holding only the rows whose text actually changed
# MAGIC (work_id -> cleaned abstract + rebuilt inverted index), and `CreateWorksBase` LEFT JOINs
# MAGIC it over the backfill CTE. This mirrors the `openalex.institutions.affiliation_strings_repair`
# MAGIC overlay from oxjob #801 (see walden CLAUDE.md) and buys three things a rewrite would not:
# MAGIC
# MAGIC 1. **Non-destructive** — the 273 GB / 150.6M-row source table is never touched; reverting
# MAGIC    is a one-line change in the CreateWorksBase CTE.
# MAGIC 2. **Zero logic drift** — the cleaning runs through the *actual* shipped library
# MAGIC    (`openalex.dlt.transform.udf_abstract_features`), not a hand-copied UC UDF that would
# MAGIC    then have to be kept byte-identical with `text_clean.py` forever.
# MAGIC 3. **No recurring cost** — one-time build; the nightly CreateWorksBase pays only a join
# MAGIC    against a few-million-row table.
# MAGIC
# MAGIC The abstract and its inverted index are produced by a **single** call to
# MAGIC `udf_abstract_features`, so they derive from byte-identical text (oxjob #191.1 invariant),
# MAGIC and the overlay row carries both or neither.
# MAGIC
# MAGIC **MANUAL TRIGGER ONLY.** Re-runnable, with two different reasons to redo work:
# MAGIC `rebuild=false` (default) resumes, skipping chunks the ledger already records;
# MAGIC `rebuild=true` re-cleans every staged row but **keeps** the staging table (use after a
# MAGIC `text_clean.py` change — the gate is unchanged, so the staged rows are still the right
# MAGIC rows); `rescan=true` additionally drops staging and re-scans the 273 GB source (only
# MAGIC needed if the GATE or the source table changed).

# COMMAND ----------

# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.60-py3-none-any.whl
# MAGIC %restart_python

# COMMAND ----------

import time

from pyspark.sql import functions as F

from openalex.dlt.transform import udf_abstract_features

dbutils.widgets.dropdown("rebuild", "false", ["false", "true"], "Re-clean everything (keeps staging)")
dbutils.widgets.dropdown("rescan", "false", ["false", "true"], "Also re-scan the source (drops staging)")

REBUILD = dbutils.widgets.get("rebuild") == "true"
# The two reasons to re-run are different and cost wildly different amounts:
#   text_clean.py changed  -> the GATE is unchanged, so the staged rows are still exactly the
#                             right rows. Re-clean them. `rebuild=true`. Cheap.
#   the GATE changed, or   -> the staged set itself is wrong. Re-scan the 273 GB source.
#   the source changed        `rescan=true`. Expensive (~12 min of pure scan).
# Defaulting rebuild to keep staging is what makes a cleaner-logic fix cheap to redo.
RESCAN = dbutils.widgets.get("rescan") == "true"

SOURCE_TABLE = "openalex.abstracts.abstracts_backfill"
STAGE_TABLE = "openalex.abstracts.abstracts_backfill_corrupt_stage"
LEDGER_TABLE = "openalex.abstracts.abstracts_backfill_repair_chunks"
TARGET_TABLE = "openalex.abstracts.abstracts_backfill_repair"

# oxjob #2689: build into another table (its own stage and ledger beside it), so a rebuild never leaves the live overlay
# half-empty: diff the build against the live overlay, then swap it in with one INSERT OVERWRITE (one Delta commit;
# revert = RESTORE TABLE ... TO VERSION AS OF the version before). Empty = the live overlay, as before.
dbutils.widgets.text("build_table", "", "Build into this table instead of the live overlay")
BUILD_TABLE = dbutils.widgets.get("build_table").strip()
if BUILD_TABLE and BUILD_TABLE != TARGET_TABLE:
    STAGE_TABLE, LEDGER_TABLE, TARGET_TABLE = f"{BUILD_TABLE}_stage", f"{BUILD_TABLE}_chunks", BUILD_TABLE
# oxjob #1040: the rows whose stored inverted index names a word as two keys (Step 2a), staged once like STAGE_TABLE
REPEATED_KEY_STAGE_TABLE = f"{TARGET_TABLE}_repeated_keys_stage"

# Number of work_id-modulo chunks. Each is an independent clean+append with a ledger row,
# so a killed run resumes without redoing finished chunks (workspace batch-job rule 2).
N_CHUNKS = 8

# Corruption gate. MUST stay byte-identical with the detector used in ACCEPTANCE.md and in the
# #807 before/after verification queries — a gate that disagrees between call sites is what
# splits a record across two answers (walden CLAUDE.md). Written with explicit \u escapes so
# the mojibake ranges survive copy/paste between notebooks, SQL cells, and job configs.
GATE_ENTITY = r"&[A-Za-z][A-Za-z0-9]*;|&#[0-9]+;|&#[xX][0-9A-Fa-f]+;"
GATE_TAG = r"<(/[a-zA-Z]|[a-zA-Z])[^>]*>"
GATE_MOJIBAKE = (
    "[\\u00c2-\\u00df][\\u0080-\\u00bf]"
    "|[\\u00e0-\\u00ef][\\u0080-\\u00bf]{2}"
    "|[\\u00f0-\\u00f4][\\u0080-\\u00bf]{3}"
)
# oxjob #2059: a leading "Abstract" heading, any case (the cleaner decides which ones go)
GATE_HEADING = r"^\s*(?i:a ?bstract)"
# oxjob #2570: a line break before closing punctuation or after an opening bracket (the cleaner decides)
GATE_WRAP = r"\n[\s\p{Z}\x{85}\x{1C}-\x{1F}]*[,:;.?!)\]]|[(\[][\s\p{Z}\x{85}\x{1C}-\x{1F}]*\n"
# oxjob #2689: a sentence or heading join with no space ("response.Starting", "Objective:The", "MethodsThe"). Broader than
# what text_clean.space_sentence_joins changes, on purpose (any letter or a combining mark before the mark; the heading
# words in any case): the cleaner decides, and a broad gate only costs a few more staged rows.
GATE_GLUE = (
    r'[\p{L}\p{N})\]%"”’»]\p{M}*[.?!]["”’»)]?\p{Lu}'
    r'|(?iu:Abstract|Background|Backgrounds|Objective|Objectives|Aim|Aims|Purpose|Purposes|Method|Methods|Methodology|Result|Results|Conclusion|Conclusions|Introduction|Discussion|Findings|Design|Setting|Settings|Participants|Patients|Intervention|Interventions|Measurements|Significance|Limitations|Implications|Context|Highlights|Summary|Keywords|Resumen|Resumo|Objetivo|Objetivos|Metodología|Metodologia|Método|Métodos|Resultados|Conclusión|Conclusiones|Conclusão|Conclusões|Introducción|Introdução|Contexte|Méthodes|Résultats|Hintergrund|Methoden|Ergebnisse|Schlussfolgerung|Schlussfolgerungen|Zusammenfassung|Fazit|Résumé)\p{M}*:\p{L}'
    r'|(Background|Objectives?|Aims?|Purpose|Methods|Methodology|Results|Conclusions?|Introduction|Discussion|Findings|Highlights)[A-Z][a-z]'
)
# oxjob #2729: invisible characters and line-break hyphens ('my\u00adocardial', 'deficien- cies'); the gate lives in
# dlt_utils, shared with CleanLocationAbstracts; broad on purpose, the cleaner decides.
from openalex.dlt.text_clean import GATE_HIDDEN_WORDS
# oxjob #3426: typed-out formula codes ('/sub 2/', '/spl mu/', '{sub 2}', '{gamma}') and private-use characters; the gate
# lives in dlt_utils, shared with CleanLocationAbstracts; broad on purpose (any '{word}'), the cleaner decides. A build
# with this gate needs rescan=true (a new stage) into its own build_table.
from openalex.dlt.text_clean import GATE_FORMULA_CODES
GATE = (f"({GATE_ENTITY})|({GATE_TAG})|({GATE_MOJIBAKE})|({GATE_HEADING})|({GATE_WRAP})|({GATE_GLUE})|({GATE_HIDDEN_WORDS})"
        f"|({GATE_FORMULA_CODES})")

print(f"source  : {SOURCE_TABLE}")
print(f"stage   : {STAGE_TABLE}")
print(f"ledger  : {LEDGER_TABLE}")
print(f"target  : {TARGET_TABLE}")
print(f"rebuild : {REBUILD}")

# COMMAND ----------

if REBUILD or RESCAN:
    # TRUNCATE, not DROP, for the target: CreateWorksBase LEFT JOINs it on every nightly run,
    # so the table must never stop existing — a dropped table turns a rebuild window into a
    # broken end2end. The ledger has no readers, so dropping it is fine.
    if spark.catalog.tableExists(TARGET_TABLE):
        spark.sql(f"TRUNCATE TABLE {TARGET_TABLE}")
        print(f"truncated {TARGET_TABLE}")
    spark.sql(f"DROP TABLE IF EXISTS {LEDGER_TABLE}")
    print(f"dropped {LEDGER_TABLE}")

if RESCAN:
    spark.sql(f"DROP TABLE IF EXISTS {STAGE_TABLE}")
    spark.sql(f"DROP TABLE IF EXISTS {REPEATED_KEY_STAGE_TABLE}")
    print(f"dropped {STAGE_TABLE} and {REPEATED_KEY_STAGE_TABLE} — the source will be re-scanned")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — stage the corrupted rows (one full scan of the 273 GB source)
# MAGIC
# MAGIC The gated scan is the expensive part, so it happens exactly once and lands in a staging
# MAGIC table. Every later step reads the (few-million-row) staging table instead.

# COMMAND ----------

if spark.catalog.tableExists(STAGE_TABLE):
    staged = spark.table(STAGE_TABLE).count()
    print(f"staging already exists: {staged:,} rows — skipping scan")
else:
    t0 = time.time()
    (
        spark.table(SOURCE_TABLE)
        .filter(F.col("abstract").isNotNull())
        .filter(F.col("abstract").rlike(GATE))
        .select("work_id", "abstract")
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(STAGE_TABLE)
    )
    staged = spark.table(STAGE_TABLE).count()
    print(f"staged {staged:,} corrupted rows in {time.time() - t0:,.0f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — clean each chunk through the shipped library, append to the overlay
# MAGIC
# MAGIC Only rows whose text actually *changed* are kept: the gate is deliberately broad (the #801
# MAGIC mojibake detector is FP-heavy on French typographic NBSP) while `clean_text` is
# MAGIC conservative and returns its input untouched when it can't repair confidently. Filtering
# MAGIC on `cleaned <> original` is what turns the broad gate into a precise overlay.

# COMMAND ----------

spark.sql(
    f"CREATE TABLE IF NOT EXISTS {LEDGER_TABLE} "
    "(chunk INT, rows_in BIGINT, rows_changed BIGINT, seconds DOUBLE, finished_at TIMESTAMP)"
)

done = {r.chunk for r in spark.table(LEDGER_TABLE).select("chunk").collect()}
print(f"chunks already done: {sorted(done) or 'none'}")

for chunk in range(N_CHUNKS):
    if chunk in done:
        print(f"[chunk {chunk + 1}/{N_CHUNKS}] already done — skipping")
        continue

    t0 = time.time()
    part = spark.table(STAGE_TABLE).filter(F.pmod(F.col("work_id"), F.lit(N_CHUNKS)) == chunk)
    rows_in = part.count()

    cleaned = (
        part.withColumnRenamed("abstract", "abstract_original")
        .withColumn("_f", udf_abstract_features(F.col("abstract_original")))
        .select(
            "work_id",
            "abstract_original",
            F.col("_f.abstract").alias("abstract"),
            F.col("_f.abstract_inverted_index").alias("abstract_inverted_index"),
        )
        # Carry both fields or neither: CreateWorksBase swaps them as a pair, so an overlay row
        # with a cleaned abstract but a NULL index would publish a work whose searched text and
        # inverted index disagree (oxjob #191.1).
        .filter(
            F.col("abstract").isNotNull()
            & F.col("abstract_inverted_index").isNotNull()
            & (F.col("abstract") != F.col("abstract_original"))
        )
        .drop("abstract_original")
    )

    (
        cleaned.write.format("delta")
        .mode("overwrite" if not spark.catalog.tableExists(TARGET_TABLE) else "append")
        .option("mergeSchema", "false")
        .saveAsTable(TARGET_TABLE)
    )

    rows_changed = (
        spark.table(TARGET_TABLE)
        .filter(F.pmod(F.col("work_id"), F.lit(N_CHUNKS)) == chunk)
        .count()
    )
    seconds = time.time() - t0

    spark.sql(
        f"INSERT INTO {LEDGER_TABLE} VALUES "
        f"({chunk}, {rows_in}, {rows_changed}, {seconds}, current_timestamp())"
    )
    rate = rows_in / seconds if seconds else 0
    remaining = N_CHUNKS - chunk - 1
    print(
        f"[chunk {chunk + 1}/{N_CHUNKS}] in={rows_in:,} changed={rows_changed:,} "
        f"({seconds:,.0f}s, {rate:,.0f} rows/s) — ETA {remaining * seconds / 60:,.1f} min"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2a — put back the words a repeated index key hid (oxjob #1040)
# MAGIC
# MAGIC Some legacy rows store an inverted index that names one word as two keys: W2566358801 has "development" at
# MAGIC [21, 227, 239] and again at [261]. A JSON reader keeps only the last key, so the API dropped positions 21, 227
# MAGIC and 239, and the snapshot wrote both keys (most loaders refuse that). The stored `abstract` was itself rebuilt
# MAGIC from the index the same way, so it lacks the same words ("economic and social created by the WHO"). The index
# MAGIC is the source: merge each repeated key's positions, spell the text from the merged index, and send that text
# MAGIC through the shipped cleaner (`udf_abstract_features`), so text and index come from one call (#191.1). The rows
# MAGIC MERGE over Step 2's row for the same work (built from the short text); 2b and 2c run after and still win.
# MAGIC Revert: delete this step, then a `rebuild=true` run (Step 2's rows come back for the cleaned works; the rest
# MAGIC fall back to the stored row).

# COMMAND ----------

import json

import pandas as pd

# A key is a JSON string right after "{" or ","; inside the index's values only digits follow a ",", so this finds
# every key. Kept as one constant: the dry run (oxjobs #1040 work/) counted the class with exactly this pattern.
# Possessive ("*+", oxjob #3426): the greedy form recurses once per character in Java's regex, so a long key overflowed
# the stack on a non-Photon cluster (14 Dec 2026). It finds the same keys (161.6M on 1.01M rows, 0 rows differ).
INDEX_KEY_PATTERN = r'[{,]\s*"((?:[^"\\]|\\.)*+)"\s*:'


def merged_index_text(index_s):
    """oxjob #1040: the text a stored inverted index spells once each repeated key's positions are merged (the
    positions in order, one word each). None when the index isn't a JSON object of word -> list of positions, or two
    different words claim one position: the work then keeps its stored row."""
    if not isinstance(index_s, str):
        return None
    try:
        pairs = json.loads(index_s, object_pairs_hook=list)
    except ValueError:
        return None
    if not isinstance(pairs, list) or not all(isinstance(p, tuple) for p in pairs):
        return None
    word_at = {}
    for word, positions in pairs:
        if not isinstance(positions, list):
            return None
        for p in positions:
            if type(p) is not int or p < 0:
                return None
            if word_at.setdefault(p, word) != word:
                return None
    return " ".join(word_at[p] for p in sorted(word_at)) or None


@F.pandas_udf("string")
def _merged_index_text(index: pd.Series) -> pd.Series:
    return index.apply(merged_index_text)


if spark.catalog.tableExists(REPEATED_KEY_STAGE_TABLE):
    print(f"{REPEATED_KEY_STAGE_TABLE} already exists — skipping scan")
else:
    t0 = time.time()
    keys = F.regexp_extract_all(F.col("abstract_inverted_index"), F.lit(INDEX_KEY_PATTERN), F.lit(1))
    (
        spark.table(SOURCE_TABLE)
        .filter(F.col("abstract_inverted_index").isNotNull())
        .filter(F.size(keys) > F.size(F.array_distinct(keys)))
        .select("work_id", "abstract_inverted_index")
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(REPEATED_KEY_STAGE_TABLE)
    )
    print(f"staged {spark.table(REPEATED_KEY_STAGE_TABLE).count():,} rows in {time.time() - t0:,.0f}s")

(
    spark.table(REPEATED_KEY_STAGE_TABLE)
    .withColumn("_f", udf_abstract_features(_merged_index_text(F.col("abstract_inverted_index"))))
    .select("work_id", F.col("_f.abstract").alias("abstract"),
            F.col("_f.abstract_inverted_index").alias("abstract_inverted_index"))
    # both or neither, as in Step 2 (#191.1)
    .filter(F.col("abstract").isNotNull() & F.col("abstract_inverted_index").isNotNull())
    .createOrReplaceTempView("repeated_keys_merged")
)
merge_metrics = spark.sql(f"""
    MERGE INTO {TARGET_TABLE} t
    USING repeated_keys_merged a
    ON t.work_id = a.work_id
    WHEN MATCHED THEN UPDATE SET t.abstract = a.abstract, t.abstract_inverted_index = a.abstract_inverted_index
    WHEN NOT MATCHED THEN INSERT (work_id, abstract, abstract_inverted_index)
      VALUES (a.work_id, a.abstract, a.abstract_inverted_index)
""").collect()[0].asDict()
# 2026-12-01 dry run: 788,386 staged, all of them written (167,524 update a Step 2 row, the rest insert)
print(f"repeated index keys merged, of {spark.table(REPEATED_KEY_STAGE_TABLE).count():,} staged rows: {merge_metrics}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2b — re-apply the accent restores (oxjob #2161)
# MAGIC
# MAGIC `openalex.abstracts.backfill_accent_restores` holds legacy abstracts whose accents were put back from the
# MAGIC work's own page (or an in-house twin): its text folds to exactly the text this overlay serves, so it replaces
# MAGIC this overlay's row for those works. A rebuild above TRUNCATEs the overlay, so this step MERGEs them back,
# MAGIC every run (idempotent; one row per work, never a duplicate). Revert of #2161: TRUNCATE that table first, then
# MAGIC its job README's revert.

# COMMAND ----------

from openalex.dlt.text_clean import space_sentence_joins
from openalex.dlt.transform import (_inverted_index_from_cleaned, abstract_features_struct_type, clean_if_formula_codes,
                                    clean_if_hidden_words)
import pandas as pd


@F.pandas_udf(abstract_features_struct_type)
def _spaced_features(abstract: pd.Series, index: pd.Series) -> pd.DataFrame:
    """oxjob #2689: only the sentence-join rule, never the whole cleaner again; except a text #2729's rules change,
    which goes through the whole 0.3.51 cleaner (its output is a fixpoint of the cleaner), and so does a text #3426's
    formula-code / private-use rules change (0.3.60). A row they change gets its index
    rebuilt from the new text (#191.1); every other row keeps its text and index as they are, and no row is dropped."""
    rows = []
    for a, i in zip(abstract, index):
        if not isinstance(a, str):
            rows.append((a, i))
            continue
        n = clean_if_hidden_words(a) or clean_if_formula_codes(a) or space_sentence_joins(a)
        rows.append((n, _inverted_index_from_cleaned(n)) if n and n != a else (a, i))
    return pd.DataFrame(rows, columns=["abstract", "abstract_inverted_index"])


def _recleaned_view(table, where, view):
    """The restored / extracted texts get the narrow rules too (oxjob #2689, #2729)."""
    (spark.table(table).where(where)
     .withColumn("_f", _spaced_features(F.col("abstract"), F.col("abstract_inverted_index")))
     .select("work_id", F.col("_f.abstract").alias("abstract"),
             F.col("_f.abstract_inverted_index").alias("abstract_inverted_index"))
     .createOrReplaceTempView(view))


ACCENTS_TABLE = "openalex.abstracts.backfill_accent_restores"
if spark.catalog.tableExists(ACCENTS_TABLE):
    _recleaned_view(ACCENTS_TABLE, "true", "accent_restores_recleaned")
    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} t
        USING (SELECT work_id, abstract, abstract_inverted_index FROM accent_restores_recleaned) a
        ON t.work_id = a.work_id
        WHEN MATCHED THEN UPDATE SET t.abstract = a.abstract, t.abstract_inverted_index = a.abstract_inverted_index
        WHEN NOT MATCHED THEN INSERT (work_id, abstract, abstract_inverted_index)
          VALUES (a.work_id, a.abstract, a.abstract_inverted_index)
    """)
    print(f"re-applied {spark.table(ACCENTS_TABLE).count():,} accent restores from {ACCENTS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2c — re-apply the abstracts cut out of landing-page text (oxjob #2575)
# MAGIC
# MAGIC `openalex.abstracts.backfill_page_text_extracts` holds, for legacy texts that are a whole Literatum / Atypon landing
# MAGIC page flattened (title, authors, menus, citation, cited-by lists) with the work's real abstract inside, that
# MAGIC abstract alone (text + inverted index built with the same cleaner as the ingest path). It replaces this overlay's
# MAGIC row for those works; a rebuild above TRUNCATEs the overlay, so this step MERGEs them back every run (idempotent,
# MAGIC one row per work). No work is in both this table and the accent restores. Rows #2575's revert marks
# MAGIC 'reverted:...' are skipped; the revert (oxjobs #2575 work/revert.sql) restores the prior overlay rows kept here.

# COMMAND ----------

EXTRACTS_TABLE = "openalex.abstracts.backfill_page_text_extracts"
if spark.catalog.tableExists(EXTRACTS_TABLE):
    _recleaned_view(EXTRACTS_TABLE, "label_version NOT LIKE 'reverted:%'", "page_text_extracts_recleaned")
    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} t
        USING (SELECT work_id, abstract, abstract_inverted_index FROM page_text_extracts_recleaned) a
        ON t.work_id = a.work_id
        WHEN MATCHED THEN UPDATE SET t.abstract = a.abstract, t.abstract_inverted_index = a.abstract_inverted_index
        WHEN NOT MATCHED THEN INSERT (work_id, abstract, abstract_inverted_index)
          VALUES (a.work_id, a.abstract, a.abstract_inverted_index)
    """)
    n_extracts = spark.table(EXTRACTS_TABLE).where("label_version NOT LIKE 'reverted:%'").count()
    print(f"re-applied {n_extracts:,} landing-page abstracts from {EXTRACTS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — verify

# COMMAND ----------

total_in = spark.table(STAGE_TABLE).count()
total_out = spark.table(TARGET_TABLE).count()
print(f"gated rows        : {total_in:,}")
print(f"overlay rows      : {total_out:,}  ({100.0 * total_out / total_in:.1f}% of gated)")

residue = spark.table(TARGET_TABLE).filter(F.col("abstract").rlike(GATE)).count()
print(f"overlay rows still matching the gate: {residue:,}")
print("  (expected: a small conservative residue of rare mojibake leads and legit literal")
print("   ampersand-sequences, exactly as in #801 — NOT expected to be zero)")

display(spark.table(LEDGER_TABLE).orderBy("chunk"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — spot-check a sample by eye

# COMMAND ----------

display(
    spark.table(STAGE_TABLE).alias("s")
    .join(spark.table(TARGET_TABLE).alias("t"), "work_id")
    .select(
        "work_id",
        F.substring(F.col("s.abstract"), 1, 300).alias("before"),
        F.substring(F.col("t.abstract"), 1, 300).alias("after"),
    )
    .limit(50)
)
