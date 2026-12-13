"""The registrations whose titles mean nearly the same as a national register's, in any language (oxjob #3265).

Two registrations of one trial often share no number, and their titles no word: one is German, the other English. This
step finds each such record's nearest titles with a multilingual text model, only as candidates: a small model screens
them and the model review decides (`pair_judge_any.py`).

`refresh(spark, sides, vectors, neighbors, registries, also=None)`: sides is BuildRegistryPairs' table (registry, number, side JSON).
1. Every title and scientific title not yet in `vectors` is embedded (about $3 per million texts; a normal night has a
   few thousand new ones). The first 256 of the model's 1,024 numbers are kept, scaled to length 1, as 16-bit floats.
2. Every title of `registries` is compared with every title of every other registry, and each record's `TOP` nearest
   records of each other registry scoring at least `MIN_SCORE`, and at most `GAP` below the best of them, are written to `neighbors` (a, b, score).
   The pairs of `also` (a, b) are written whatever their rank, with their own score, or 0 without a vector for both.
   shortcut: every run compares everything (about 90,000 titles with 1.3M), though few change; past a few times that,
   redo only the records that changed or had a changed neighbour.
The temp view `titles_left` names the records with a title that has no vector yet.
"""
MODEL = "databricks-qwen3-embedding-0-6b"
DIMS = 256
# Both measured in #3265 on pairs where one record cites the other (Swiss and Argentine registers, mostly in another
# language than ClinicalTrials.gov): these settings find 83% and 96% of them, 3 and 0.75 find 80% and 94%.
TOP = 8
MIN_SCORE = 0.75       # cosine; 0.70 would find 3% more for 60% more screening
GAP = 0.06             # a true partner scores within this of the record's best title in that registry: 97% (Swiss), 99% (others)
BLOCKS = 24            # target titles per block: about 55,000 of 1.3M, 30 MB as 16-bit floats
MAX_NEW = 2_000_000    # texts embedded in one run: more means something is wrong upstream


def refresh(spark, sides, vectors, neighbors, registries, also=None):
    import pandas as pd
    from pyspark.sql import functions as F

    spark.sql(f"""CREATE TABLE IF NOT EXISTS {vectors} (text_hash STRING, vec BINARY)
        COMMENT 'Title vectors for the clinical trial pair step: {MODEL}, first {DIMS} numbers, unit length, float16'""")
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW neighbor_texts AS
        SELECT registry, number, text, sha2(text, 256) text_hash FROM (
          SELECT registry, number, trim(regexp_replace(t, '\\\\s+', ' ')) text FROM (
            SELECT registry, number, explode(array_distinct(array(get_json_object(side, '$.title'), get_json_object(side, '$.sci')))) t
            FROM {sides} WHERE side IS NOT NULL)) WHERE length(text) >= 15""")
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
        SELECT t.registry, t.number, t.text_hash FROM neighbor_texts t LEFT ANTI JOIN {vectors} v ON v.text_hash = t.text_hash""")
    if todo:
        new.createOrReplaceTempView("neighbor_new")
        got = spark.sql(f"SELECT text_hash, ai_query('{MODEL}', substring(text, 1, 1500), failOnError => false) r FROM neighbor_new")
        (got.select("text_hash", pack(F.col("r.result")).alias("vec")).where("vec IS NOT NULL")
         .write.mode("append").saveAsTable(vectors))
        left = spark.sql("SELECT count(DISTINCT text_hash) n FROM titles_left").first().n
        print(f"titles without a vector after this run: {left}")
        if left > max(50, 0.01 * todo):   # the rest are tried again next run
            raise RuntimeError(f"TITLE_NEIGHBORS: {left} of {todo} titles could not be embedded")

    regs = ", ".join(f"'{r}'" for r in registries)
    vec = spark.sql(f"SELECT t.registry, t.number, v.vec FROM neighbor_texts t JOIN (SELECT text_hash, first(vec) vec FROM {vectors} GROUP BY 1) v USING (text_hash)")
    ask = vec.where(f"registry IN ({regs})").crossJoin(spark.range(BLOCKS).withColumnRenamed("id", "block"))
    target = vec.withColumn("block", F.pmod(F.xxhash64("registry", "number"), F.lit(BLOCKS)))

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
                A, areg, anum = mat(part), part["registry"].to_numpy(), part["number"].to_numpy()
                for r, B in M.items():
                    S = A @ B.T
                    k = min(2 * TOP, S.shape[1])   # a record has up to two titles
                    best = np.argpartition(-S, k - 1, axis=1)[:, :k]
                    for i in range(len(part)):
                        if areg[i] != r:
                            out += [(areg[i], anum[i], r, num[rows[r][j]], float(S[i, j])) for j in best[i] if S[i, j] >= MIN_SCORE]
        return pd.DataFrame(out, columns=["registry", "number", "o_registry", "o_number", "score"])
    near = ask.groupBy("block").cogroup(target.groupBy("block")).applyInPandas(
        nearest, "registry string, number string, o_registry string, o_number string, score float")
    near.createOrReplaceTempView("neighbor_hits")
    vec.createOrReplaceTempView("neighbor_vecs")

    @F.pandas_udf("float")
    def dot(x: pd.Series, y: pd.Series) -> pd.Series:
        import numpy as np
        f = lambda v: np.frombuffer(v, dtype=np.float16).astype(np.float32)  # noqa: E731
        return pd.Series([0.0 if p is None or q is None else float(f(p) @ f(q)) for p, q in zip(x, y)])
    spark.sql(f"""SELECT p.a, p.b, x.vec xv, y.vec yv FROM {also or "(SELECT '' a, '' b WHERE false)"} p
        LEFT JOIN neighbor_vecs x ON p.a = concat(x.registry, ':', x.number) LEFT JOIN neighbor_vecs y ON p.b = concat(y.registry, ':', y.number)"""
              ).select("a", "b", dot("xv", "yv").alias("score")).createOrReplaceTempView("neighbor_also")
    spark.sql(f"""CREATE OR REPLACE TABLE {neighbors}
        COMMENT 'Nearest titles between clinical trial registries: candidates for the model review, never pairs by themselves (title_neighbors.py)' AS
        WITH best AS (SELECT registry, number, o_registry, o_number, max(score) score FROM neighbor_hits GROUP BY 1, 2, 3, 4),
          ranked AS (SELECT *, row_number() OVER w n, max(score) OVER (PARTITION BY registry, number, o_registry) top
                     FROM best WINDOW w AS (PARTITION BY registry, number, o_registry ORDER BY score DESC, o_number))
        SELECT a, b, max(score) score FROM (
          SELECT least(concat(registry, ':', number), concat(o_registry, ':', o_number)) a,
                 greatest(concat(registry, ':', number), concat(o_registry, ':', o_number)) b, score FROM ranked WHERE n <= {TOP} AND score >= top - {GAP}
          UNION ALL SELECT a, b, score FROM neighbor_also) GROUP BY 1, 2""")
    print(f"near titles: {spark.table(neighbors).count()} candidate pairs")
