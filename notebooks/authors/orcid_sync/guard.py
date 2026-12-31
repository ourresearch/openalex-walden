# Databricks notebook source
# oxjob #3346: the ORCID Sync's move guard. Journals print an ORCID iD beside the wrong coauthor often enough that a printed iD alone
# is right for only about 6 in 10 of the seats it would take off a profile with another iD. So plan.sql holds every printed-iD move
# ('unguarded') until this task has read it: one cheap model call per move, on a card with the seat, the ORCID record and a sample of
# both profiles' papers, asking whose seat it is. Any answer but went_to keeps the seat where it is. Scored on 400 panel-judged moves
# (20 Dec 2026): it held 104 of 107 wrong moves and 4 of 262 right ones; what it let through was 95% to 99% right.
# Runs after the plan, so a move first planned today goes tomorrow. Answers are kept (openalex.authors.orcid_sync_guard): a move is
# read once. A normal day has a few dozen moves (under a cent); MAX_SEATS and MAX_USD bound a wave, the rest wait for the next run.
# An outage loses nothing: unread seats stay held. The task fails when most reads fail, and, after its reads, once fewer than two of the
# scored providers still serve the model: one provider leaving never stops the check, and the task is red before the last one goes (both
# left at once on 26 Dec 2026, and new moves waited two days).
# The question and the card are #2225's move card (oxjobs work/movecard.py, work/move_guard.sql), word for word: a change needs a new score.
# A seat whose iD has no profile left (bucket mint_printed) is asked with PROMPT_NEW: the same question, but TO is a new, empty profile
# for the owner. Its own score: oxjob #3346 ACCEPTANCE.md "Nightly mint" (work/orcid_sync/v2/score_mint_guard.py). Those seats are read only
# while that bucket is on, after every other move, and an iD's seats together, in the order plan.sql takes them.
# Revert: DELETE FROM openalex.authors.author_orcid_sync_control WHERE bucket LIKE '%printed%' stops the moves this task allows.
import collections
import concurrent.futures as cf
import json
import time

import requests

dbutils.widgets.text("plan_table", "openalex.authors.orcid_sync_candidates")
dbutils.widgets.text("guard_table", "openalex.authors.orcid_sync_guard")
dbutils.widgets.text("scratch", "openalex.transient.orcid_sync_guard_")
dbutils.widgets.text("max_seats", "40000")
dbutils.widgets.text("max_usd", "10")
# how fast it reads: a wave run by hand raises these (each chunk waits for its slowest read, so a bigger chunk wastes less)
dbutils.widgets.text("chunk", "1000")
dbutils.widgets.text("conc", "100")
dbutils.widgets.text("max_min", "60")
PLAN, GUARD, T = (dbutils.widgets.get(k) for k in ("plan_table", "guard_table", "scratch"))
MAX_SEATS, MAX_USD = int(dbutils.widgets.get("max_seats")), float(dbutils.widgets.get("max_usd"))
MAX_MIN, CONC, CHUNK = (int(dbutils.widgets.get(k)) for k in ("max_min", "conc", "chunk"))
MODEL = "deepseek/deepseek-v4.1-flash-1214"
# Each provider here gave the guard's answers on the judged seats: oxjob #3346 ACCEPTANCE.md "Guard route repair". Score a new one there
# (work/orcid_sync/v2/score_providers.py) before adding it.
ROUTE = {"order": ["relace/fp8", "deepinfra/fp8", "parasail/fp8"], "allow_fallbacks": False}
KEY = dbutils.secrets.get("openrouter", "api_key")


def finish(reads, usd):
    """End the task: red when OpenRouter's public list has fewer than two of ROUTE's providers left for the model, else the day's counts."""
    try:
        d = requests.get(f"https://openrouter.ai/api/v1/models/{MODEL}/endpoints", timeout=60).json()
        tags = {e["tag"] for e in d["data"]["endpoints"]}
    except Exception as e:  # the list is only a warning: the reads themselves show whether a route works
        print("provider list not read:", type(e).__name__, str(e)[:200])
        tags = set(ROUTE["order"])
    left = [p for p in ROUTE["order"] if p in tags]
    print("scored providers still serving:", left, "gone:", [p for p in ROUTE["order"] if p not in tags], flush=True)
    if len(left) < 2:
        raise RuntimeError(f"the reads are done ({reads}), but only {left} of {ROUTE['order']} still serve {MODEL}: score another provider (oxjob #3346)")
    dbutils.notebook.exit(json.dumps({"reads": reads, "usd": usd, "providers": left}))


# COMMAND ----------
# The cards: each seat, 12 sampled papers of each profile (13 drawn, the moving paper dropped) and the ORCID record.
CARDS = """
CREATE OR REPLACE TABLE {T}seats AS
SELECT DISTINCT p.work_id, p.author_sequence AS seq, p.orcid AS o, p.from_author_id, p.to_author_id, p.bucket, p.seat_name FROM {PLAN} p
LEFT ANTI JOIN {GUARD} g ON g.work_id = p.work_id AND g.author_sequence = p.author_sequence AND g.orcid = p.orcid
  AND g.to_author_id <=> p.to_author_id AND g.from_author_id <=> p.from_author_id AND g.seat_name <=> p.seat_name
WHERE p.hold = 'unguarded' AND (p.bucket <> 'mint_printed' OR p.mode = 'on')
ORDER BY bucket = 'mint_printed', CASE WHEN bucket = 'mint_printed' THEN xxhash64(o) END, xxhash64(work_id, seq) LIMIT {MAX_SEATS};

CREATE OR REPLACE TABLE {T}smp AS
WITH g AS (SELECT * FROM {T}seats),
prof AS (SELECT DISTINCT from_author_id AS author_id, o FROM g WHERE from_author_id IS NOT NULL UNION SELECT DISTINCT to_author_id, o FROM g WHERE to_author_id IS NOT NULL),
pw AS (SELECT p.author_id, p.o, wc.work_id, wc.author_sequence AS seq, w.publication_year AS y
       FROM prof p JOIN openalex.works.work_authors_curated wc ON wc.author_id = p.author_id
       JOIN openalex.works.openalex_works w ON w.id = wc.work_id AND NOT coalesce(w.is_xpac, false))
SELECT author_id, o, work_id, seq, y, rk, n, y0, y1 FROM (
  SELECT pw.*, row_number() OVER (PARTITION BY author_id, o ORDER BY xxhash64(work_id, seq, 22254)) AS rk,
         count(*) OVER (PARTITION BY author_id, o) AS n, min(y) OVER (PARTITION BY author_id, o) AS y0, max(y) OVER (PARTITION BY author_id, o) AS y1
  FROM pw) WHERE rk <= 13;

CREATE OR REPLACE TABLE {T}seatinfo AS
WITH need AS (SELECT DISTINCT work_id, seq FROM {T}smp UNION SELECT DISTINCT work_id, seq FROM {T}seats),
w AS (SELECT id AS work_id, publication_year y, substr(title, 1, 170) title, coalesce(primary_location.source.display_name, primary_location.raw_source_name) venue,
             primary_topic.subfield.display_name field FROM openalex.works.openalex_works WHERE id IN (SELECT DISTINCT work_id FROM need)),
au AS (SELECT wc.work_id, wc.author_sequence seq, wc.raw_author_name nm, wc.raw_affiliation_strings aff FROM openalex.works.work_authors_curated wc
       WHERE wc.work_id IN (SELECT DISTINCT work_id FROM need)),
na AS (SELECT work_id, count(*) n_auth FROM au GROUP BY 1)
SELECT need.work_id, need.seq, named_struct('name_as_printed', me.nm, 'affiliation', slice(filter(coalesce(me.aff, array()), z -> z <> ''), 1, 2),
         'title', w.title, 'venue', w.venue, 'year', CAST(w.y AS STRING), 'field', w.field, 'authors_on_paper', max(na.n_auth),
         'nearest_coauthors', slice(transform(array_sort(collect_list(struct(abs(oa.seq - need.seq) AS dd, oa.nm AS nm))), z -> z.nm), 1, 6)) AS s
FROM need JOIN w USING (work_id) LEFT JOIN na ON na.work_id = need.work_id LEFT JOIN au me ON me.work_id = need.work_id AND me.seq = need.seq
LEFT JOIN au oa ON oa.work_id = need.work_id AND oa.seq <> need.seq
GROUP BY need.work_id, need.seq, me.nm, me.aff, w.title, w.venue, w.y, w.field;

CREATE OR REPLACE TABLE {T}profiles AS
WITH pr AS (SELECT DISTINCT t.work_id, t.author_sequence AS seq, upper(right(t.raw_orcid, 19)) AS o FROM openalex.authors.author_orcid_seats_trusted t
            WHERE t.work_id IN (SELECT DISTINCT work_id FROM {T}smp))
SELECT m.author_id, m.o, to_json(named_struct('name', first(au2.display_name), 'papers', first(m.n), 'years', concat(CAST(first(m.y0) AS STRING), '-', CAST(first(m.y1) AS STRING)),
         'sample', transform(array_sort(collect_list(struct(m.rk AS rk, m.work_id AS work_id, struct(si.s.*, pr.o IS NOT NULL AS journal_printed_this_orcid) AS s))),
                             x -> named_struct('work_id', x.work_id, 's', x.s)))) AS p
FROM {T}smp m
JOIN {T}seatinfo si ON si.work_id = m.work_id AND si.seq = m.seq
LEFT JOIN pr ON pr.work_id = m.work_id AND pr.seq = m.seq AND pr.o = m.o
LEFT JOIN openalex.authors.openalex_authors au2 ON au2.id = m.author_id
GROUP BY m.author_id, m.o;

CREATE OR REPLACE TABLE {T}cards AS
WITH rec AS (
  SELECT upper(orcid) AS o, to_json(named_struct(
          'names', filter(concat(array(trim(concat(coalesce(given_names, ''), ' ', coalesce(family_name, '')))), array(credit_name), coalesce(other_names, array())), x -> x IS NOT NULL AND x <> ''),
          'employment_education', slice(transform(affiliations, z -> named_struct('section', z.section, 'org', z.org_name, 'department', z.department, 'role', z.role, 'start', z.start_date, 'end', z.end_date)), 1, 12),
          'works_listed', size(coalesce(works, array())),
          'some_listed_works', slice(transform(works, z -> named_struct('title', substr(z.title, 1, 150), 'journal', z.journal_title, 'year', left(z.publication_date, 4))), 1, 25))) AS r
  FROM openalex.orcid.records WHERE status = 'active' AND upper(orcid) IN (SELECT DISTINCT o FROM {T}seats)
  QUALIFY row_number() OVER (PARTITION BY upper(orcid) ORDER BY last_modified_date DESC) = 1)
SELECT g.*, to_json(si.s) AS seat, pf.p AS from_p, pt.p AS to_p, rec.r AS record,
       CAST(floor((row_number() OVER (ORDER BY g.bucket = 'mint_printed', CASE WHEN g.bucket = 'mint_printed' THEN xxhash64(g.o) END, xxhash64(g.work_id, g.seq)) - 1) / {CHUNK}) AS INT) AS chunk
FROM {T}seats g JOIN {T}seatinfo si ON si.work_id = g.work_id AND si.seq = g.seq
LEFT JOIN {T}profiles pf ON pf.author_id = g.from_author_id AND pf.o = g.o
LEFT JOIN {T}profiles pt ON pt.author_id = g.to_author_id AND pt.o = g.o
LEFT JOIN rec ON rec.o = g.o
"""
for q in CARDS.format(T=T, PLAN=PLAN, GUARD=GUARD, MAX_SEATS=MAX_SEATS, CHUNK=CHUNK).split(";\n"):
    t0 = time.time()
    spark.sql(q)
    print(f"{time.time() - t0:6.0f}s {q.strip().splitlines()[0]}", flush=True)
    if "{T}seats AS".format(T=T) in q and not spark.table(f"{T}seats").limit(1).count():
        finish({}, 0)

# COMMAND ----------
# The question, word for word #2225's movecard.py.
PROMPT = """You are auditing a scholarly database (OpenAlex). A SEAT is one byline on one paper: the name as printed there, standing for one real person. OpenAlex groups seats into author PROFILES, one per person. An automatic process is about to move the SEAT below {from_clause} to profile TO, which carries the ORCID iD of the OWNER (the person whose ORCID record is shown). Decide whose seat it is, with ordinary bibliometric judgment: name forms and how common they are, affiliations, field, coauthors, years, career path. Common names collide; one person's work can span topics, places and decades; an ORCID record can be thin, or list works its owner never wrote (automatic importers); journals occasionally print an iD beside the wrong coauthor.

OWNER, from their own ORCID record:
{record}

THE SEAT:
{seat}
Why the process moves it: {why}.

Profile TO (where the seat would go; it carries the OWNER's iD): "{to_name}", {to_papers} papers, years {to_years}. A random sample of {to_ns} of its other papers (journal_printed_this_orcid = the journal printed the OWNER's iD beside this name):
{to_sample}

{from_block}

Answer:
1. whose: "went_to" if the person on this seat is the person of profile TO (TO carries the OWNER's iD: when TO is the OWNER's, this means the seat is the OWNER's; choose this also when profile FROM is the same person as TO: the move is then right); "left" if the seat belongs to the person (or one of the people) of profile FROM who is not TO's person, so the seat is right where it is and the move would be wrong; "neither" if the seat is someone else's, neither TO's person nor FROM's; "unsure" only if the evidence cannot decide.
2. to_is_owner: is profile TO mainly the OWNER's? yes, no, or unsure.
3. reason: one or two sentences."""
# the same question for an iD no profile holds: TO is a new, empty profile, so the owner's ORCID record is all there is to compare with
PROMPT_NEW = """You are auditing a scholarly database (OpenAlex). A SEAT is one byline on one paper: the name as printed there, standing for one real person. OpenAlex groups seats into author PROFILES, one per person. An automatic process is about to move the SEAT below {from_clause} to a NEW, empty profile for the OWNER (the person whose ORCID record is shown), who has no OpenAlex profile yet. Decide whose seat it is, with ordinary bibliometric judgment: name forms and how common they are, affiliations, field, coauthors, years, career path. Common names collide; one person's work can span topics, places and decades; an ORCID record can be thin, or list works its owner never wrote (automatic importers); journals occasionally print an iD beside the wrong coauthor.

OWNER, from their own ORCID record:
{record}

THE SEAT:
{seat}
Why the process moves it: {why}.

{from_block}

Answer:
1. whose: "went_to" if the person on this seat is the OWNER; "left" if the seat belongs to the person (or one of the people) of profile FROM who is not the OWNER, so the seat is right where it is and the move would be wrong; "neither" if the seat is someone else's, neither the OWNER's nor FROM's; "unsure" only if the evidence cannot decide.
2. to_is_owner: always "yes" (the new profile is the OWNER's).
3. reason: one or two sentences."""
SCHEMA = {"type": "object", "additionalProperties": False, "required": ["whose", "to_is_owner", "reason"], "properties": {
    "whose": {"type": "string", "enum": ["went_to", "left", "neither", "unsure"]}, "to_is_owner": {"type": "string", "enum": ["yes", "no", "unsure"]},
    "reason": {"type": "string"}}}
WHY = {"printed": "the journal printed the OWNER's iD beside this byline",
       "claim": "the OWNER's ORCID record lists this paper's DOI, and this byline is the only one on the paper that fits the record's surname and first initial"}


def dj(v):
    return json.dumps(v, ensure_ascii=False)


def profile(p, skip_work):
    p = json.loads(p)  # to_json drops NULL fields: a profile with no publication years has no "years"
    return {"name": p.get("name"), "papers": p.get("papers"), "years": p.get("years") or "unknown",
            "sample": [x["s"] for x in p["sample"] if x["work_id"] != skip_work][:12]}


def prompt(c):
    def lines(xs):
        return "\n".join(dj(x) for x in xs) or "none"
    if c["from_author_id"] is not None:
        f = profile(c["from_p"], c["work_id"])
        from_clause = "from profile FROM"
        from_block = (f'Profile FROM (where the seat sits now): "{f["name"]}", {f["papers"]} papers, years {f["years"]}. A random sample of '
                      f'{len(f["sample"])} of its other papers:\n' + lines(f["sample"]))
    else:
        from_clause = "(which sits on no profile now)"
        from_block = 'The seat sits on no profile now (there is no FROM profile), so "left" does not apply.'
    if c["bucket"] == "mint_printed":
        return PROMPT_NEW.format(from_clause=from_clause, record=dj(json.loads(c["record"])), seat=dj(json.loads(c["seat"])), why=WHY["printed"],
                                 from_block=from_block)
    t = profile(c["to_p"], c["work_id"])
    return PROMPT.format(from_clause=from_clause, record=dj(json.loads(c["record"])), seat=dj(json.loads(c["seat"])),
                         why=WHY["printed" if c["bucket"].startswith("printed") else "claim"], to_name=t["name"], to_papers=t["papers"],
                         to_years=t["years"], to_ns=len(t["sample"]), to_sample=lines(t["sample"]), from_block=from_block)


# COMMAND ----------
st = collections.Counter()
usd, start = 0.0, time.time()
http = requests.Session()
http.mount("https://", requests.adapters.HTTPAdapter(pool_connections=CONC, pool_maxsize=CONC))


def ask(c):
    """One move -> (answer, or why there is none, dollars). No answer: the seat stays held and is tried again on the next run."""
    if not c["record"] or (not c["to_p"] and c["bucket"] != "mint_printed") or (c["from_author_id"] is not None and not c["from_p"]):
        return "no card", 0.0  # a record or profile with nothing to show: never passed off to the model as a seat on no profile
    if time.time() - start > MAX_MIN * 60:
        return "out of time", 0.0
    body = {"model": MODEL, "messages": [{"role": "user", "content": prompt(c)}], "reasoning": {"effort": "low"}, "usage": {"include": True},
            "provider": ROUTE, "response_format": {"type": "json_schema", "json_schema": {"name": "v", "strict": True, "schema": SCHEMA}}}
    cost = 0.0
    for attempt in range(3):
        try:
            d = http.post("https://openrouter.ai/api/v1/chat/completions", json=body, timeout=180, headers={"Authorization": f"Bearer {KEY}"}).json()
            if "choices" not in d:
                raise RuntimeError(str(d.get("error") or d))
            cost += float((d.get("usage") or {}).get("cost") or 0.0005)
            v = json.loads(d["choices"][0]["message"]["content"])
            if v.get("whose") in SCHEMA["properties"]["whose"]["enum"]:
                return v, cost
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:200]}"
            if attempt == 2:
                print("failed:", err, flush=True)
        time.sleep(2 + 5 * attempt)
    return "failed", cost


n_chunks = spark.sql(f"SELECT coalesce(max(chunk) + 1, 0) FROM {T}cards").first()[0]
print("cards:", spark.table(f"{T}cards").count(), "in", n_chunks, "chunks", flush=True)
for k in range(n_chunks):
    if usd >= MAX_USD or time.time() - start > MAX_MIN * 60:
        print(f"stopped at chunk {k} of {n_chunks}: ${usd:.2f}, {(time.time() - start) / 60:.0f} min; the rest wait for the next run")
        break
    cards = [r.asDict() for r in spark.sql(f"SELECT * FROM {T}cards WHERE chunk = {k}").collect()]
    with cf.ThreadPoolExecutor(CONC) as ex:
        got = list(ex.map(ask, cards))
    usd += sum(c for _, c in got)
    rows = [(int(c["work_id"]), int(c["seq"]), c["o"], c["from_author_id"], c["to_author_id"], v["whose"], v.get("to_is_owner"), v.get("reason"), MODEL,
             "orcid-sync-guard-mint" if c["bucket"] == "mint_printed" else "orcid-sync-guard", c["seat_name"]) for c, (v, _) in zip(cards, got) if isinstance(v, dict)]
    st.update(v["whose"] if isinstance(v, dict) else v for v, _ in got)
    if rows:
        spark.createDataFrame(rows, "work_id BIGINT, author_sequence BIGINT, orcid STRING, from_author_id BIGINT, to_author_id BIGINT, whose STRING, "
                                    "to_is_owner STRING, reason STRING, model STRING, source STRING, seat_name STRING").createOrReplaceTempView("new_reads")
        spark.sql(f"INSERT INTO {GUARD} (work_id, author_sequence, orcid, from_author_id, to_author_id, whose, to_is_owner, reason, model, source, seat_name, read_at) "
                  "SELECT *, current_timestamp() FROM new_reads")
    print(f"chunk {k + 1}/{n_chunks}: {dict(st)} ${usd:.4f}", flush=True)

asked = sum(st.values()) - st["no card"] - st["out of time"]
if asked >= 5 and st["failed"] > asked / 2:
    raise RuntimeError(f"{st['failed']} of {asked} reads failed: is {MODEL} still served by {ROUTE['order']}?")
finish(dict(st), round(usd, 4))
