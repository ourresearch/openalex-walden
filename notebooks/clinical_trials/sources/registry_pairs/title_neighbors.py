"""The registrations whose titles mean nearly the same as a national register's, in any language (oxjob #3265).

Two registrations of one trial often share no number, and their titles no word: one is German, the other English. This
step finds each such record's nearest titles with a multilingual text model, only as candidates: a small model screens
them and the model review decides (`pair_judge_any.py`).

`write_english(spark, raw, sides, titles, registries, model)`: a small model reads each national record once and writes the two English
titles ClinicalTrials.gov would give it, because a title written for patients in German can rank its English partner below dozens of others.
About $0.0003 a record; a record is read again when its own title changes, and titles written for another version of it are never used.

`refresh(spark, sides, titles, vectors, neighbors, registries, also=None)`: sides is BuildRegistryPairs' table (registry, number, side JSON).
1. Every title and scientific title, and every English title written for a record, not yet in `vectors` is embedded (about $3 per million texts; a normal night has a
   few thousand new ones). The first 256 of the model's 1,024 numbers are kept, scaled to length 1, as 16-bit floats.
2. Every title of `registries` is compared with every title of every other registry, and the `TOP` records of each other
   registry nearest to it, scoring at least `MIN_SCORE` (ISRCTN: its `FLOOR`) and at most `GAP` below the best of them, are written to `neighbors` (a, b, score).
   A record's own titles, its brief English title and its official one each get such a list; the English ones search `ENGLISH` only.
   `score` is the best of them, `own`, `brief` and `official` the three apart (null below `MIN_SCORE`): an English title scores higher
   than a German one whatever the trial, so which of two partners is nearer is asked of each kind by itself (pair_any._twins).
   The pairs of `also` (a, b, same) are written whatever their rank, with their own scores, or 0 without a vector for both, and where one was
   called the same trial, so is every partner within `TWIN` of it: what could contradict a match never falls off the list.
   `found` is false for pairs the search alone would not have listed, so a test of the search can leave them out.
   shortcut: every run compares everything (about 90,000 titles with 1.3M), though few change; past a few times that,
   redo only the records that changed or had a changed neighbour.
The temp view `titles_left` names the records with a title that has no vector yet, or no English titles yet.
"""
MODEL = "databricks-qwen3-embedding-0-6b"
DIMS = 256
# Measured in #3265 on records that print their ClinicalTrials.gov number, hidden here. These settings find the trial for this share of
# them by the record's own title, and with the English titles: Swiss 83% and 96%, Argentine 96% and 98%, French 98% and 99%.
TOP = 8
MIN_SCORE = 0.75       # cosine; 0.70 and a gap of 0.10 would find 0.5% more for a third more screening
FLOOR = {"isrctn": 0.85}   # below it, 1 of the 1,833 pairs the judge read was one trial (above it, 79 of 1,144)
GAP = 0.06
ENGLISH = ("nct", "isrctn")   # the registries whose titles are in English
PROMPT = """Below is one registration from a national registry of clinical studies. The same study may also be registered on ClinicalTrials.gov, where records are in English. Write the two titles it would have there: "brief", as a registrant would word it for the public, and "official", with the design, the drug or procedure, the condition and the participants. Keep drug names, acronyms and protocol codes as they are. Use only what the record says.
Answer with one JSON object and nothing else: {"brief": "...", "official": "..."}

"""
BLOCKS = 24            # target titles per block: about 55,000 of 1.3M, 30 MB as 16-bit floats
MAX_NEW = 2_000_000    # texts embedded in one run: more means something is wrong upstream
MAX_ENGLISH = 60_000   # records the small model reads in one run; a normal night has a few hundred
TITLE_HASH = "sha2(concat_ws(' ', get_json_object(side, '$.title'), get_json_object(side, '$.sci')), 256)"


def write_english(spark, raw, sides, titles, registries, model):
    from pyspark.sql import functions as F

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {titles} (registry STRING, number STRING, title_hash STRING, brief STRING, official STRING, model STRING, written_at TIMESTAMP)
        COMMENT 'English titles a small model wrote for national trial registrations, to search with only; never shown (title_neighbors.py)'""")
    regs = ", ".join(f"'{r}'" for r in registries if r not in ENGLISH)
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW english_left AS
        SELECT s.registry, s.number, s.title_hash FROM (SELECT registry, number, {TITLE_HASH} title_hash
          FROM {sides} WHERE side IS NOT NULL AND registry IN ({regs or "''"})) s
        LEFT ANTI JOIN {titles} t ON t.registry = s.registry AND t.number = s.number AND t.title_hash = s.title_hash""")
    todo = spark.sql("SELECT count(*) n FROM english_left").first().n
    print(f"records to write English titles for: {todo}")
    if not todo:
        return
    if todo > MAX_ENGLISH:
        raise RuntimeError(f"TITLE_NEIGHBORS: {todo} records to write English titles for in one run")
    # The study itself comes after the long lists of places in a French record. Numbers of other registries are masked, so the titles come
    # from the record's own words and a test on records that print their partner's number is fair.
    (spark.sql(f"""SELECT l.*, regexp_replace(substring(coalesce(get_json_object(r.raw, '$.source'), r.raw), 1, 12000), '(?i)(NCT|ISRCTN)[ -]?[0-9]{{8}}', '[a number]') record
        FROM english_left l JOIN {raw} r ON r.registry = l.registry AND r.registration_number = l.number AND r.source_removed_at IS NULL""")
     .withColumn("prompt", F.concat(F.lit(PROMPT), "record")).repartition(32).createOrReplaceTempView("english_ask"))
    # an answer without titles is kept too, so the record isn't asked again every night; a call that failed is
    spark.sql(f"""INSERT INTO {titles} SELECT registry, number, title_hash, get_json_object(j, '$.brief'), get_json_object(j, '$.official'), '{model}', current_timestamp()
        FROM (SELECT *, regexp_extract(r.result, '(?s)\\\\{{.*\\\\}}', 0) j FROM (
          SELECT registry, number, title_hash, ai_query('{model}', prompt, failOnError => false) r FROM english_ask)) WHERE r.result IS NOT NULL""")
    left = spark.sql("SELECT count(*) n FROM english_left").first().n
    empty = spark.sql(f"SELECT count(*) n FROM {titles} WHERE brief IS NULL AND official IS NULL").first().n
    print(f"without English titles after this run: {left}; answers without titles, kept from all runs: {empty}")
    if empty > max(50, 0.01 * spark.table(titles).count()):   # the model's answers changed shape: forget them, so the records are asked again
        spark.sql(f"DELETE FROM {titles} WHERE brief IS NULL AND official IS NULL")
        raise RuntimeError(f"TITLE_NEIGHBORS: {empty} answers without titles")
    if left > max(50, 0.01 * todo) or left == todo > 5:
        raise RuntimeError(f"TITLE_NEIGHBORS: no English titles for {left} of {todo} records")


def refresh(spark, sides, titles, vectors, neighbors, registries, also=None):
    """After write_english."""
    import pandas as pd
    from pair_any import TWIN
    from pyspark.sql import functions as F
    english = ", ".join(f"'{r}'" for r in ENGLISH)

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {vectors} (text_hash STRING, vec BINARY)
        COMMENT 'Title vectors for the clinical trial pair step: {MODEL}, first {DIMS} numbers, unit length, float16'""")
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW neighbor_texts AS
        SELECT registry, number, kind, text, sha2(text, 256) text_hash FROM (
          SELECT registry, number, kind, trim(regexp_replace(t, '\\\\s+', ' ')) text FROM (
            SELECT registry, number, 'own' kind, explode(array_distinct(array(get_json_object(side, '$.title'), get_json_object(side, '$.sci')))) t
            FROM {sides} WHERE side IS NOT NULL
            UNION ALL SELECT registry, number, stack(2, 'brief', brief, 'official', official) AS (kind, t) FROM (
              SELECT t.registry, t.number, max_by(t.brief, t.written_at) brief, max_by(t.official, t.written_at) official
              FROM {titles} t JOIN (SELECT registry, number, {TITLE_HASH} title_hash FROM {sides} WHERE side IS NOT NULL) s
                ON s.registry = t.registry AND s.number = t.number AND s.title_hash = t.title_hash GROUP BY 1, 2)))
        WHERE length(text) >= 15""")
    new = spark.sql(f"""SELECT text_hash, first(text) text FROM neighbor_texts t
        WHERE NOT EXISTS (SELECT 1 FROM {vectors} v WHERE v.text_hash = t.text_hash) GROUP BY 1""")
    todo = new.count()
    print(f"titles to embed: {todo}")
    if todo > MAX_NEW:
        raise RuntimeError(f"TITLE_NEIGHBORS: {todo} new titles in one run")

    @F.pandas_udf("binary")
    def pack(v: pd.Series) -> pd.Series:
        import numpy as np

        def one(x):
            if x is None or len(x) < DIMS:
                return None
            a = np.asarray(x[:DIMS], dtype=np.float32)
            return (a / (np.linalg.norm(a) or 1)).astype(np.float16).tobytes()
        return v.map(one)
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW titles_left AS
        SELECT t.registry, t.number, t.text_hash FROM neighbor_texts t LEFT ANTI JOIN {vectors} v ON v.text_hash = t.text_hash
        UNION ALL SELECT registry, number, title_hash FROM english_left""")
    if todo:
        new.createOrReplaceTempView("neighbor_new")
        got = spark.sql(f"SELECT text_hash, ai_query('{MODEL}', substring(text, 1, 1500), failOnError => false) r FROM neighbor_new")
        (got.select("text_hash", pack(F.col("r.result")).alias("vec")).where("vec IS NOT NULL")
         .write.mode("append").saveAsTable(vectors))
        left = spark.sql(f"SELECT count(DISTINCT text_hash) n FROM neighbor_texts t LEFT ANTI JOIN {vectors} v ON v.text_hash = t.text_hash").first().n
        print(f"titles without a vector after this run: {left}")
        if left > max(50, 0.01 * todo) or left == todo > 5:   # the rest are tried again next run
            raise RuntimeError(f"TITLE_NEIGHBORS: {left} of {todo} titles could not be embedded")

    regs = ", ".join(f"'{r}'" for r in registries)
    vec = spark.sql(f"SELECT t.registry, t.number, t.kind, v.vec FROM neighbor_texts t JOIN (SELECT text_hash, first(vec) vec FROM {vectors} GROUP BY 1) v USING (text_hash)")
    ask = vec.where(f"registry IN ({regs})").crossJoin(spark.range(BLOCKS).withColumnRenamed("id", "block"))
    target = vec.where("kind = 'own'").drop("kind").withColumn("block", F.pmod(F.xxhash64("registry", "number"), F.lit(BLOCKS)))

    def nearest(a, b):
        import numpy as np
        out = []
        if len(a) and len(b):
            mat = lambda d: np.frombuffer(b"".join(d["vec"]), dtype=np.float16).reshape(len(d), DIMS).astype(np.float32)  # noqa: E731
            breg = b["registry"].to_numpy()
            rows = {r: np.flatnonzero(breg == r) for r in sorted(set(breg))}
            M = {r: mat(b.iloc[i]) for r, i in rows.items()}
            num = b["number"].to_numpy()
            for at in range(0, len(a), 500):
                part = a.iloc[at:at + 500]
                A, areg, anum, kind = mat(part), part["registry"].to_numpy(), part["number"].to_numpy(), part["kind"].to_numpy()
                for r, B in M.items():
                    asks = np.flatnonzero((areg != r) & ((kind == "own") | (r in ENGLISH)))
                    if not len(asks):
                        continue
                    S, floor = A[asks] @ B.T, FLOOR.get(r, MIN_SCORE)
                    k = min(2 * TOP, S.shape[1])   # a record has up to two titles
                    best = np.argpartition(-S, k - 1, axis=1)[:, :k]
                    for at_s, i in enumerate(asks):
                        out += [(areg[i], anum[i], kind[i], r, num[rows[r][j]], float(S[at_s, j])) for j in best[at_s] if S[at_s, j] >= floor]
        return pd.DataFrame(out, columns=["registry", "number", "kind", "o_registry", "o_number", "score"])
    near = ask.groupBy("block").cogroup(target.groupBy("block")).applyInPandas(
        nearest, "registry string, number string, kind string, o_registry string, o_number string, score float")
    near.createOrReplaceTempView("neighbor_hits")
    vec.selectExpr("concat(registry, ':', number) id", "kind", f"registry IN ({english}) english", "vec").createOrReplaceTempView("neighbor_vecs")

    @F.pandas_udf("float")
    def dot(x: pd.Series, y: pd.Series) -> pd.Series:
        import numpy as np
        f = lambda v: np.frombuffer(v, dtype=np.float16).astype(np.float32)  # noqa: E731
        return pd.Series([float(f(p) @ f(q)) for p, q in zip(x, y)], dtype="float32")
    spark.sql(f"SELECT a, b, same FROM {also or '(SELECT 1 a, 1 b, true same WHERE false)'}").createOrReplaceTempView("neighbor_read")
    # the same comparisons as the search makes: an English title against the titles of an English registry only
    spark.sql("""SELECT p.a, p.b, CASE WHEN x.kind = 'own' THEN y.kind ELSE x.kind END kind, x.vec xv, y.vec yv FROM neighbor_read p
        JOIN neighbor_vecs x ON x.id = p.a JOIN neighbor_vecs y ON y.id = p.b
        WHERE x.kind = 'own' AND (y.kind = 'own' OR x.english) OR y.kind = 'own' AND y.english"""
              ).select("a", "b", "kind", dot("xv", "yv").alias("score")).createOrReplaceTempView("neighbor_also")
    by_kind = ", ".join(f"max(score) FILTER (WHERE kind = '{k}' AND score >= {MIN_SCORE}) {k}" for k in ("own", "brief", "official"))
    spark.sql(f"""CREATE OR REPLACE TABLE {neighbors}
        COMMENT 'Nearest titles between clinical trial registries: candidates for the model review, never pairs by themselves (title_neighbors.py)' AS
        WITH best AS (SELECT registry, number, kind, o_registry, least(concat(registry, ':', number), concat(o_registry, ':', o_number)) a,
                        greatest(concat(registry, ':', number), concat(o_registry, ':', o_number)) b, max(score) score
                      FROM neighbor_hits GROUP BY ALL),
          ranked AS (SELECT b.*, row_number() OVER (PARTITION BY b.registry, b.number, b.kind, b.o_registry ORDER BY b.score DESC, b.a, b.b) n,
                       max(b.score) OVER w top, min(CASE WHEN p.same THEN b.score END) OVER w same
                     FROM best b LEFT JOIN neighbor_read p ON p.a = b.a AND p.b = b.b WINDOW w AS (PARTITION BY b.registry, b.number, b.kind, b.o_registry))
        SELECT a, b, max(score) score, {by_kind}, max(found) found FROM (
          SELECT a, b, kind, score, n <= {TOP} AND score >= top - {GAP} found, coalesce(score >= same - {TWIN}, false) kept FROM ranked
          UNION ALL SELECT a, b, kind, score, false, true FROM neighbor_also
          UNION ALL SELECT a, b, 'none', 0, false, true FROM neighbor_read) GROUP BY 1, 2 HAVING max(found) OR max(kept)""")
    print(f"near titles: {spark.table(neighbors).count()} candidate pairs")
