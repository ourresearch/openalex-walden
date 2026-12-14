"""One more look before a national record starts a trial of its own (oxjob #3265).

The near-title list is short (title_neighbors.TOP), so a record whose titles have many neighbours can miss its own trial: in a
check of records about to start one, most of those we held already had never had the right pair read, though its title scored
0.84-0.91, or both records print a number no other rule compares (a Swiss ethics number, a code under another sponsor's name).
Here a small model sees the record's card and one longer list: its nearest titles on ClinicalTrials.gov and ISRCTN, its nearest among the
ClinicalTrials.gov trials with a site in the register's own country, and the records that share a number or an acronym with it. Pairs
already read are left out. It names those that could be the same study. They join the near titles and are read
like those, first by the small model as a pair, then by the judge; one that shares a number or an acronym goes straight to the judge.
It can only add pairs to read: it never groups two records and never clears one.

A record is looked at once for each wording of its titles (table `registry_last_looks`); until then it waits without a trial.
"""
import re

VERSION = "screen-list-v1"   # " screen-" in a verdict's judge marks a small model's word (pair_any._screened_out)
NAMED, SHARES = "named from the longer list", "named from the longer list, shares a number or an acronym"   # why a pair is a 'maybe'
TITLES, HOME_TITLES, EXTRA = 12, 20, 8   # on one list: nearest titles of all, nearest in the country, number or acronym matches
HOME = {"drks": "Germany", "eclaire": "France", "humres": "Switzerland", "renis": "Argentina", "healthcanada": "Canada", "tfda": "Taiwan",
        "omon": "Netherlands", "repec": "Peru"}   # as ClinicalTrials.gov writes them
COMMON = 10                  # a number or an acronym on more records than this says nothing
PICKS = 3
PROMPT = """Below is one registration of a clinical study from a national registry, then a numbered list of registrations from ClinicalTrials.gov and ISRCTN. Is the same study on the list: one study, with the same participants, registered a second time? The national record may be in another language, give only its own country's part, or name a local sponsor or contract firm. Most of the time the study is not on the list.
Name the registrations that could well be the same study, likeliest first, at most three; a careful reviewer reads those in full. Leave out another study of the same drug, disease or programme (another phase, dose question, population or an extension).
Answer with one JSON object and nothing else: {"could_be": [<list numbers>]}

The registration
"""
# a code or an approval number: letters, digits and - . / in one run, with a digit in it; a date isn't one
NUMBER = r"[A-Z0-9]+(?:[-./_][A-Z0-9]+)+|[A-Z]+[0-9][A-Z0-9]{3,}|[0-9]{6,}"
DATE = r"^((19|20)[0-9]{6}|(19|20)[0-9]{2}[-./][0-9]{1,2}([-./][0-9]{1,2}.*)?|[0-9]{1,2}[-./][0-9]{1,2}([-./][0-9]{2,4})?)$"
ACRONYM = r"\b[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)*\b"   # capitals inside a title; four characters or more count


def picks(text, size):
    """The list numbers in an answer, or None for an unreadable one (asked again next run)."""
    mt = re.search(r'"could_be"\s*:\s*\[([^\]]*)\]', text or "")
    if mt is None:
        return None
    return list(dict.fromkeys(int(x) for x in re.findall(r"\d+", mt.group(1)) if 1 <= int(x) <= size))[:PICKS]


def lists(spark, ids, raw, sides, verdicts, dims, blocks):
    """Temp view `look_lists` (id, n, o, score, line): for each of `ids`, the records on its list in order. Reads title_neighbors' view of
    the title vectors, so it runs after `title_neighbors.refresh`. A pair that has been read, by the judge or the pair screen, is left out."""
    import pandas as pd
    from pyspark.sql import functions as F
    spark.createDataFrame([(x,) for x in ids], "id string").createOrReplaceTempView("look_ids")

    def nearest(a, b):
        import numpy as np
        out = []
        if len(a) and len(b):
            mat = lambda d: np.frombuffer(b"".join(d["vec"]), dtype=np.float16).reshape(len(d), dims).astype(np.float32)  # noqa: E731
            M, num, sites = mat(b), b["id"].to_numpy(), b["sites"].fillna("")
            a = a.assign(reg=a["id"].str.split(":").str[0])
            for reg, mine in a.groupby("reg"):
                home = np.flatnonzero(sites.str.contains(f'"{HOME[reg]}"', regex=False)) if reg in HOME else np.array([], dtype=int)
                for where, rows, most in (("all", np.arange(len(b)), TITLES), ("home", home, HOME_TITLES)):
                    k = min(2 * most, len(rows))   # a record has up to two titles
                    if not k:
                        continue
                    B = M[rows]
                    for at in range(0, len(mine), 500):
                        part = mine.iloc[at:at + 500]
                        S, who = mat(part) @ B.T, part["id"].to_numpy()
                        best = np.argpartition(-S, k - 1, axis=1)[:, :k]
                        out += [(who[i], num[rows[j]], where, float(S[i, j])) for i in range(len(part)) for j in best[i]]
        return pd.DataFrame(out, columns=["id", "o", "place", "score"])
    flags = ", ".join(f"""IF(contains(names, '"{c}"'), '"{c}"', NULL)""" for c in HOME.values())
    spark.sql(f"""SELECT id, concat_ws('', {flags}) sites FROM (SELECT concat('nct:', registration_number) id,
          get_json_object(raw, '$.protocolSection.contactsLocationsModule.locations[*].country') names
        FROM {raw} WHERE registry = 'nct' AND source_removed_at IS NULL)""").createOrReplaceTempView("look_sites")
    block = F.pmod(F.xxhash64("id"), F.lit(blocks))
    ask = spark.sql("SELECT v.id, v.vec FROM neighbor_vecs v JOIN look_ids USING (id)").crossJoin(spark.range(blocks).withColumnRenamed("id", "block"))
    target = spark.sql("SELECT v.id, v.vec, s.sites FROM neighbor_vecs v LEFT JOIN look_sites s USING (id) WHERE v.english AND v.kind = 'own'").withColumn("block", block)
    (ask.groupBy("block").cogroup(target.groupBy("block")).applyInPandas(nearest, "id string, o string, place string, score float")
     .createOrReplaceTempView("look_titles"))
    tokens = lambda text, pattern: f"array_distinct(regexp_extract_all({text}, r'{pattern}', 0))"  # noqa: E731
    title = "concat_ws(' ', get_json_object(s.side, '$.title'), get_json_object(s.side, '$.sci'))"
    spark.sql(f"""CREATE OR REPLACE TEMPORARY VIEW look_lists AS
        WITH anchor AS (SELECT concat(registry, ':', number) id, side FROM {sides} WHERE side IS NOT NULL AND registry IN ('nct', 'isrctn')),
          own AS (SELECT l.id, {title} title, get_json_object(s.side, '$.acronym') acronym, r.raw FROM look_ids l JOIN {sides} s ON s.registry = split(l.id, ':', 2)[0] AND s.number = split(l.id, ':', 2)[1]
            JOIN {raw} r ON r.registry = s.registry AND r.registration_number = s.number AND r.source_removed_at IS NULL),
          a_num AS (SELECT DISTINCT id, x FROM (SELECT id, explode({tokens("upper(get_json_object(side, '$.protocol'))", NUMBER)}) x FROM anchor)
            WHERE length(x) >= 6 AND x RLIKE '[0-9]' AND NOT x RLIKE r'{DATE}'),
          a_acr AS (SELECT DISTINCT id, upper(get_json_object(side, '$.acronym')) x FROM anchor WHERE length(get_json_object(side, '$.acronym')) >= 4),
          rare AS (SELECT 'number' kind, x, count(*) n FROM a_num GROUP BY 2 HAVING count(*) <= {COMMON}
            UNION ALL SELECT 'acronym', x, count(*) FROM a_acr GROUP BY 2 HAVING count(*) <= {COMMON}),
          own_num AS (SELECT id, explode({tokens("upper(raw)", NUMBER)}) x FROM own),
          shared AS (SELECT o.id, a.id o, rare.n FROM (SELECT * FROM own_num UNION SELECT id, regexp_replace(x, r'[-._/][A-Z0-9]{{1,3}}$', '') FROM own_num) o   -- a country's part may carry a suffix
              JOIN a_num a USING (x) JOIN rare ON rare.kind = 'number' AND rare.x = a.x
            UNION ALL SELECT o.id, a.id, rare.n FROM (SELECT id, explode({tokens("title", ACRONYM)}) x FROM own WHERE title <> upper(title)
                UNION SELECT id, upper(acronym) FROM own WHERE acronym IS NOT NULL) o
              JOIN a_acr a USING (x) JOIN rare ON rare.kind = 'acronym' AND rare.x = a.x),
          extra AS (SELECT id, o FROM (SELECT id, o, row_number() OVER (PARTITION BY id ORDER BY min(n), o) k FROM shared GROUP BY 1, 2) WHERE k <= {EXTRA}),
          done AS (SELECT DISTINCT a, b FROM {verdicts} WHERE judge NOT LIKE '%{VERSION}'),
          titles AS (SELECT id, o, score, row_number() OVER (PARTITION BY id, place ORDER BY score DESC, o) <= IF(place = 'all', {TITLES}, {HOME_TITLES}) listed
            FROM (SELECT id, o, place, max(score) score FROM look_titles GROUP BY 1, 2, 3)),
          near AS (SELECT id, o, max(score) score FROM titles WHERE listed GROUP BY 1, 2),
          listed AS (SELECT id, o, t.score, e.x IS NOT NULL extra FROM near t FULL JOIN (SELECT id, o, 1 x FROM extra) e USING (id, o))
        SELECT b.id, b.o, b.score, b.extra, row_number() OVER (PARTITION BY b.id ORDER BY b.extra DESC, b.score DESC NULLS LAST, b.o) n,
          concat_ws(' | ', get_json_object(a.side, '$.title'), left(get_json_object(a.side, '$.sci'), 250), concat('acronym ', get_json_object(a.side, '$.acronym')),
            concat('codes ', left(array_join(from_json(get_json_object(a.side, '$.protocol'), 'array<string>'), ', '), 100)),
            concat('sponsors ', left(array_join(from_json(get_json_object(a.side, '$.sponsors'), 'array<string>'), ', '), 100))) line
        FROM listed b JOIN anchor a ON a.id = b.o LEFT ANTI JOIN done d ON d.a = least(b.id, b.o) AND d.b = greatest(b.id, b.o)
        """)
