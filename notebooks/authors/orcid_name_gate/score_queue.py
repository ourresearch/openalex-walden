"""oxjob #3491: the daily scorer of the ORCID name gate (job ORCID Name Gate Scorer, after End 2 End).

MatchAuthors lets a seat through when its (printed name, ORCID record) pair passes test 1 and has no verdict for the record's
current names, and writes the seat to openalex.authors.orcid_name_queue. This job scores those pairs with samename 0.2.7 and
MERGEs the verdicts (rule_version v1) into openalex.authors.orcid_name_verdicts, so the gate knows them from the next night.
Seats already bound tonight whose pair is now REFUSE go to openalex.authors.orcid_name_unbind (state 'queued'), which
PrepareAuthorRematch clears when orcid_name_cleanup_control is 'on'.
Every step can run again: scored pairs leave the to-do list, and a seat enters the ledger once per profile.
The rule is the one the corpus was scored with (oxjobs #3491 work/modal_score.py), plus: a record given name that is only the
initials of the printed name ('MYL Chew' for 'Michael Yit Lin Chew') is no conflict, nor is a conflict that rests on a
transliteration ('boubares' / 'Vouvaris', 'cergii' / 'Sergey'; 22 Dec 2026). Not in SQL: samename 0.2.5's name tables
took up to 1.1 GB a process, and the SQL function ran out of memory (20 Dec 2026; 0.2.7 needs about 0.3 GB and runs in SQL).
On 21 Dec four workers beside Spark filled the 16 GB machine, one was lost and multiprocessing.Pool waited for it until the
time limit: so two workers, a pool that fails when a worker dies, and verdicts saved every 20,000 pairs. Backlog too big for a day: oxjobs #3491 work/modal_score_queue.py.
Revert: pause the job; DELETE FROM openalex.authors.orcid_name_verdicts WHERE scored_at >= '<day>' (those pairs become misses
again); DELETE FROM openalex.authors.orcid_name_unbind WHERE source LIKE 'daily-%' AND state = 'queued'.
    argv: [--days 14 --max-pairs 100000 --workers 2]
"""
import ast
import json
import re
import signal
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from difflib import SequenceMatcher
from multiprocessing import get_context

RULE, VERSION = "v1", "samename-0.2.7"
SLICE = 20000
RANK = {l: i for i, l in enumerate(["EXACT", "FOLD_EQUAL", "VARIANT", "TYPO", "COMPATIBLE", "SURNAME_ONLY", "CONFLICT", "DIFFERENT"])}
PAREN = re.compile(r"\([^)]*\)")
GP = re.compile(r"given parts that do not pair: (\[.*?\]) / (\[.*?\])")
HAN = re.compile(r"[\u3400-\u9fff]")
MUH_ABBR = {"md", "mohd", "muhd", "mhd"}
MUH = re.compile(r"^m[ou]h?h?am+[ae]d$")
# titles and degrees are not names; the same list as given_tokens in tables.sql
TITLE = re.compile(r"(?i)(?<![\w])(dr|dra|drs|prof|professor|assoc|associate|assist|assistant|mr|mrs|miss|sir|phd|"
                   r"doctor|lecturer|eng|ing)(?![\w])\.?")


def clean(n):
    n = TITLE.sub(" ", PAREN.sub(" ", n or "").strip())
    return re.sub(r"\s+", " ", n).strip(" ,;.")


def usable(n):
    return bool(n) and "deactivated" not in n.lower() and len(re.findall(r"\w+", n)) >= 2


def sane(n):  # inputs samename never finishes on; not personal names (#2818)
    return bool(n) and len(n) <= 120 and len(n.split()) <= 10 and len(HAN.findall(n)) <= 8


def refs(r):
    """The record's names in use: given + family, a parenthesised given name + family, credit name, other names."""
    out, g, f, c = [], clean(r["given"]), clean(r["family"]), clean(r["credit"])
    if g and f:
        out.append(g + " " + f)
    if f:
        out += [clean(p) + " " + f for p in re.findall(r"\(([^)]*)\)", r["given"] or "") if re.search(r"\w{2,}", clean(p) or "")]
    out.append(c)
    out += [clean(o) for o in (r["other_names"] or [])[:10]]
    return [x for x in out if usable(x) and sane(x)]


def narrow(reasons):
    """CONFLICT of full given names: words of 3+ letters on both sides, no near spelling, no prefix, not Md for Muhammad."""
    m = GP.search(" ".join(reasons or []))
    if not m:
        return False
    a, b = ast.literal_eval(m.group(1)), ast.literal_eval(m.group(2))
    if not a or not b or any(len(t) <= 2 for t in a + b):
        return False
    pairs = [(x, y) for x in a for y in b]
    if max(SequenceMatcher(None, x, y).ratio() for x, y in pairs) >= 0.75:
        return False
    if any(x.startswith(y) or y.startswith(x) for x, y in pairs):
        return False
    return not any((x in MUH_ABBR and MUH.match(y)) or (y in MUH_ABBR and MUH.match(x)) for x, y in pairs)


def unread_conflict(got, best):
    """The best answer so far is a CONFLICT only because samename 0.2.6+ reads the record's Han name given name first
    ('Jiaming Li' / '晋良 黎'; DIFFERENT before), which narrow() can't read: another CONFLICT ('Jinliang Li') replaces it.
    Without this, 24 of 84,499 stored pairs lost a right refusal (25 Dec 2026). No other tie changes."""
    return got[0] == best[0] == "CONFLICT" and any(x.startswith("name printed given name first") for x in best[2])


def initials(printed, given_tokens):
    """The record's given name is only the initials of the printed name ('MYL' / 'Michael Yit Lin Chew')."""
    t = [x for x in re.split(r"[\W\d_]+", (printed or "").lower()) if x]
    return len(given_tokens) == 1 and 2 <= len(given_tokens[0]) <= 4 and given_tokens[0] in "".join(x[0] for x in t)


class Slow(Exception):
    pass


def _alarm(*_):
    raise Slow()


def score(rows):
    from samename import compare
    signal.signal(signal.SIGALRM, _alarm)
    out = []
    for r in rows:
        name, best = r["raw_author_name"], None
        for ref in (refs(r) if sane(name) else []):
            signal.alarm(10)
            try:
                res = compare(name, ref)
                got = (res.level, ref, [str(x) for x in res.reasons])
            except Exception:  # samename error or 10 s timeout: this name says nothing
                got = None
            finally:
                signal.alarm(0)
            if got and (best is None or RANK[got[0]] < RANK[best[0]] or unread_conflict(got, best)):
                best = got
        level, ref, why = best or ("NOREF" if sane(name) else "SKIPPED", None, [])
        refuse = level == "CONFLICT" and narrow(why)
        if refuse and "transliterated" in why:
            refuse, why = False, why + ["transliterated: spelling is no evidence (#3491, 22 Dec)"]
        if refuse and initials(name, r["given_tokens"]):
            refuse, why = False, why + ["initials of the printed name (#3491, 21 Dec)"]
        out.append((name, r["orcid"], r["names_key"], "REFUSE" if refuse else "ALLOW", level, ref, why))
    return out


def pooled(rows, workers, size=250):
    """score() over the rows; raises BrokenProcessPool if a worker dies (multiprocessing.Pool would wait for ever)."""
    with ProcessPoolExecutor(workers, mp_context=get_context("fork")) as pool:
        return [x for c in pool.map(score, [rows[i:i + size] for i in range(0, len(rows), size)]) for x in c]


# the queue's pairs, then the shown name of every profile that shows an iD: a refused shown name means the iD is wrong, and the
# gate and the clean-up leave that profile alone (the first ~320,000 were scored on Modal, 22 Dec 2026; here the day's changes)
TODO = """
WITH test1 AS (
  SELECT o.display_name AS raw_author_name, n.orcid
  FROM openalex.authors.openalex_authors o
  JOIN openalex.authors.orcid_record_names n ON n.orcid = upper(right(trim(o.orcid), 19))
  WHERE size(n.given_tokens) > 0
    AND NOT array_contains(filter(split(regexp_replace(lower(o.display_name), '[^\\\\p{{L}}]+', ' '), ' '), t -> t <> ''), n.given_tokens[0])
    AND exists(array_except(filter(split(regexp_replace(lower(o.display_name), '[^\\\\p{{L}}]+', ' '), ' '), t -> t <> ''), n.family_tokens),
               t -> length(t) >= 3)
)
SELECT DISTINCT q.raw_author_name, q.orcid, n.names_key, n.given_names AS given, n.family_name AS family,
       n.credit_name AS credit, n.other_names, n.given_tokens
FROM (SELECT raw_author_name, orcid FROM openalex.authors.orcid_name_queue WHERE run_date >= date_sub(current_date(), {days})
      UNION ALL SELECT raw_author_name, orcid FROM test1) q
JOIN openalex.authors.orcid_record_names n ON n.orcid = q.orcid
WHERE NOT EXISTS (SELECT 1 FROM openalex.authors.orcid_name_verdicts v
                  WHERE v.raw_author_name = q.raw_author_name AND v.orcid = q.orcid
                    AND v.names_key = n.names_key AND v.rule_version = '{rule}')
LIMIT {limit}"""

VERDICTS = """
MERGE INTO openalex.authors.orcid_name_verdicts t
USING oxjob3491_scored s ON t.raw_author_name = s.raw_author_name AND t.orcid = s.orcid
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *"""

# only seats still on the profile; PrepareAuthorRematch checks every exemption again before it takes one off
UNBIND = """
INSERT INTO openalex.authors.orcid_name_unbind
SELECT q.work_id, q.author_sequence, q.author_id, q.orcid, q.raw_author_name, concat('daily-', current_date()), current_timestamp(),
       'queued', CAST(NULL AS DATE), CAST(NULL AS BIGINT), CAST(NULL AS TIMESTAMP), CAST(NULL AS STRING), current_timestamp()
FROM (SELECT DISTINCT work_id, author_sequence, author_id, orcid, TRIM(raw_author_name) AS raw_author_name, raw_author_name AS printed
      FROM openalex.authors.orcid_name_queue WHERE run_date >= date_sub(current_date(), {days})) q
JOIN openalex.authors.orcid_name_verdicts v
  ON v.raw_author_name = q.printed AND v.orcid = q.orcid AND v.verdict = 'REFUSE' AND v.rule_version = '{rule}'
JOIN openalex.authors.orcid_record_names n ON n.orcid = v.orcid AND n.names_key = v.names_key
JOIN openalex.works.work_authors wa ON wa.work_id = q.work_id AND wa.author_sequence = q.author_sequence AND wa.author_id = q.author_id
JOIN openalex.authors.openalex_authors o ON o.id = q.author_id
WHERE NOT EXISTS (SELECT 1 FROM openalex.authors.orcid_name_majority m WHERE m.author_id = q.author_id AND m.orcid = q.orcid)
  AND NOT EXISTS (SELECT 1 FROM openalex.authors.orcid_name_verdicts d
                  WHERE d.raw_author_name = o.display_name AND d.orcid = q.orcid AND d.verdict = 'REFUSE' AND d.rule_version = '{rule}')
  AND NOT EXISTS (SELECT 1 FROM openalex.authors.orcid_name_unbind u
                  WHERE u.work_id = q.work_id AND u.author_sequence = q.author_sequence
                    AND (u.author_id = q.author_id OR u.state IN ('queued', 'nulling', 'nulled')))"""


def main():
    from pyspark.sql import SparkSession
    arg = lambda k, d: next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k), d)
    days, limit, workers = int(arg("--days", 14)), int(arg("--max-pairs", 100000)), int(arg("--workers", 2))
    spark = SparkSession.builder.getOrCreate()
    t = time.time()
    rows = [r.asDict() for r in spark.sql(TODO.format(days=days, rule=RULE, limit=limit)).collect()]
    print(f"{len(rows)} pairs to score ({time.time() - t:.0f}s)", flush=True)
    cols = ("raw_author_name string, orcid string, names_key string, verdict string, level string, best_ref string, "
            "reasons array<string>")
    # score() reads a samename error as "says nothing" (ALLOW), so a broken install must stop here
    known = dict(raw_author_name="Huiling Liu", orcid="", names_key="", given="Yucan", family="Liu", credit=None, other_names=[],
                 given_tokens=["yucan"])
    assert pooled([known], 1)[0][3] == "REFUSE", "samename doesn't refuse Huiling Liu / Yucan Liu: broken install?"
    for i in range(0, len(rows), SLICE):  # each slice is saved, so a run that dies goes on from there
        part = rows[i:i + SLICE]
        scored = pooled(part, workers)
        assert len(scored) == len(part)
        n = {}
        for x in scored:
            n[(x[3], x[4])] = n.get((x[3], x[4]), 0) + 1
        print(f"{i + len(part)} scored in {time.time() - t:.0f}s:", json.dumps({f"{a} {b}": c for (a, b), c in sorted(n.items())}),
              flush=True)
        # a rule or library change that starts refusing widely stops here, before the slice is written: the corpus refused 7.5%
        # of pairs, the first night 0.3%, the shown names 4.8%
        refused = sum(c for (a, _), c in n.items() if a == "REFUSE")
        if len(part) >= 1000 and refused > 0.3 * len(part):
            raise SystemExit(f"{refused} of {len(part)} pairs refused: over 30%, slice not written; look why")
        (spark.createDataFrame(scored, cols)
         .selectExpr("*", f"'{RULE}' AS rule_version", f"'{VERSION}' AS samename_version", "current_timestamp() AS scored_at")
         .createOrReplaceTempView("oxjob3491_scored"))
        spark.sql(VERDICTS)
    q = spark.sql(UNBIND.format(days=days, rule=RULE)).collect()
    print("seats queued for the clean-up:", q[0][0] if q else 0, flush=True)
    if len(rows) == limit:
        raise SystemExit(f"--max-pairs {limit} reached: the rest wait for tomorrow's run")


if __name__ == "__main__":
    main()
