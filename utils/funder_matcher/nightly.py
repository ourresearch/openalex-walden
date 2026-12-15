"""The funder name matcher, nightly (oxjob #2373, round 6; PLAN-V1.md; built like utils/affiliation_matcher/nightly.py).

One stored answer per (name key, context key) in `funder_name_answers`; each name is asked once and keeps its answer (insert-only
MERGE, restart-safe per chunk). The context key is '*' unless several funders in different countries own the name; then it is the
authors' countries among the owners' countries (decide.context_key). Readers join a mention to its answer on
funder_name_key(name) and that context (READER_SQL).

Queue: distinct printed names in `funder_mentions` (by their staged name_key) with no answer a reader would find, most mentions
first, names found only as PDF tags last (tag_last), capped at max_names; or (queue_table) a given list of (qid, name, countries, rule_ids), for test sets. Per chunk: answer
by rule where decide.route says so; embed only the names bound for the LLM, while budget remains; ask the LLM picker in batches
until max_usd (estimated) or llm_deadline_min; MERGE. Names a budget or deadline cut, a failed embedding, and replies that failed
or could not be read get no row and wait for the next night; after MAX_ATTEMPTS failed asks a name is stored as 'llm_failed'
(no answer) so it stops coming back. Before all that, the sentence picker (sentence.py, run_sentences): paper-text mentions with a
context row whose name two or more funders own and whose sentence tells them apart get a bounded key, 's:' + signature, in
funder_mention_signature; each new key is asked once (at most sentence_reserve_min minutes of LLM time) and stored as one more
row of the answers table; the name-level asks then get the rest of max_minutes. An answer's key includes the owners' countries it was decided against: when the catalogue
changes them, the name is asked again and readers take the latest answer that matches.
"""
import dataclasses
import hashlib
import time
from collections import Counter, defaultdict

from . import decide as D
from . import dense as E
from . import sentence as SP
from .index import Index

MAX_ATTEMPTS = 3
RULE_COLS = ("funder_id", "name_funder_id", "starts_funder_id", "tiebreak_funder_id", "ror_funder_id", "grant_prefix_funder_id")


@dataclasses.dataclass(frozen=True)
class Tables:
    """Where the matcher reads and writes. Defaults: the FunderResolver notebook's tables (it runs first)."""
    names: str = "openalex.funders.funder_resolver_names"
    catalogue: str = "openalex.funders.funder_resolver_catalogue"
    lineage: str = "openalex.funders.funder_resolver_lineage"
    holds: str = "openalex.funders.funder_resolver_holds"
    name_table: str = "openalex.funders.funder_resolver_name_table"
    mentions: str = "openalex.funders.funder_mentions"
    context: str = "openalex.funders.funder_mention_context"         # paper text: a mention's sentence and keep-list string
    author_countries: str = "openalex.funders.funder_mention_author_countries"
    rules: str = "openalex.funders.funder_resolver_rules"          # the resolver's first and second pass, per mention
    final: str = "openalex.funders.funder_mention_resolution"      # what the readers read: written by write_final()
    numbers: str = "openalex.funders.funder_mention_numbers"
    registry: str = "openalex.funders.funder_registry_keys"
    name_key_fn: str = "openalex.funders.funder_name_key"
    funders_api: str = "openalex.funders.funders_api"
    authorships: str = "openalex.works.work_authorships"            # the abroad rule: how many authors a paper has
    ror: str = "openalex.institutions.ror"
    embeddings: str = "openalex.funders.funder_name_embeddings"
    answers: str = "openalex.funders.funder_name_answers"
    # the sentence picker (sentence.py): each paper-text mention's bounded key, rebuilt every run; titles for its prompt
    signature: str = "openalex.funders.funder_mention_signature"
    works: str = "openalex.works.openalex_works"
    # the claim verdicts (claims.py, its own job after Funder Names; final.py step 1d): one append-only table, and the tagger's
    # queue for each claim's first night (found_at) and its source (the queue's tag_last)
    verdicts: str = "openalex.funders.funder_claim_verdicts"
    claims: str = "openalex.pdf.funder_claims"
    keep_list: str = "openalex.common.funder_names_keep"    # the keep list: a paper-text string's one fixed funder id


ANSWERS_DDL = """CREATE TABLE IF NOT EXISTS {t} (
  name_key STRING NOT NULL, context_key STRING NOT NULL, name STRING, countries ARRAY<STRING>, owner_countries ARRAY<STRING>,
  funder_ids ARRAY<BIGINT> NOT NULL, status STRING, decider STRING, candidates ARRAY<BIGINT>, why STRING, mentions BIGINT,
  tier STRING, matcher_version STRING, llm_ids ARRAY<BIGINT>, run_at TIMESTAMP
) CLUSTER BY (name_key)"""
CHUNK_SCHEMA = ("name_key STRING, context_key STRING, name STRING, countries ARRAY<STRING>, owner_countries ARRAY<STRING>, "
                "funder_ids ARRAY<BIGINT>, status STRING, decider STRING, candidates ARRAY<BIGINT>, why STRING, mentions BIGINT, "
                "tier STRING, matcher_version STRING, llm_ids ARRAY<BIGINT>")

def ctx_match(a, cc, abroad=False, cca=None):
    """Does answer row `a` apply to a mention whose authors' countries are the sorted array `cc`? The one formula for readers,
    the final step and the queue (decide.context_key writes it). A sentence answer's key ('s:...', sentence.py) never equals '*'
    or a list of country codes, so this formula never reads one: only final.py's join on the mention's own signature does.
    abroad (switch abroad_single_owner; `a` from answers_home()): a '*' answer the single-owner rule gave does not apply when
    no author is from its funder's country, and an ABROAD answer applies to exactly the authors' countries it was asked for."""
    if not abroad:
        return (f"({a}.context_key = '*' OR {a}.context_key = CASE WHEN array_contains({a}.owner_countries, 'ALL') THEN array_join({cc}, ',') "
                f"ELSE array_join(array_sort(array_intersect({cc}, {a}.owner_countries)), ',') END)")
    ab, cca = D.ABROAD, cca or cc   # cca: the authors' countries as evidence for 'abroad' (final.py: empty on a paper too big to judge)
    return (f"(({a}.context_key = '*' AND NOT ({a}.home IS NOT NULL AND try_element_at({cca}, 1) IS NOT NULL AND NOT array_contains({cca}, {a}.home)))"
            f" OR {a}.context_key = CASE WHEN array_contains({a}.owner_countries, 'ALL') THEN array_join({cc}, ',')"
            f" WHEN array_contains({a}.owner_countries, '{ab}') THEN CASE WHEN try_element_at({cca}, 1) IS NOT NULL"
            f" AND try_element_at(array_intersect({cca}, {a}.owner_countries), 1) IS NULL THEN concat('{ab}', array_join({cca}, ',')) END"
            f" ELSE array_join(array_sort(array_intersect({cc}, {a}.owner_countries)), ',') END)")


def companies(catalogue, ror):
    """Catalogue funders whose ROR record is a company: never 'abroad' (decide.abroad, final.py)."""
    return (f"(SELECT DISTINCT c.funder_id FROM {catalogue} c JOIN {ror} r ON lower(regexp_extract(r.id, '([0-9a-z]{{9}})$', 1)) = c.ror_key "
            f"WHERE array_contains(r.types, 'company'))")


def answers_home(answers, catalogue, ror):
    """The answers with `home`, which ctx_match(abroad=True) reads: for a '*' answer the single-owner rule gave ('exact'), its
    funder's country in tonight's catalogue (else null; null for a company). Computed at read time, so the insert-only answers
    keep every row."""
    return (f"(SELECT a.*, CASE WHEN a.decider = 'exact' AND a.context_key = '*' AND try_element_at(a.funder_ids, 2) IS NULL "
            f"AND co.funder_id IS NULL THEN h.cc END home "
            f"FROM {answers} a LEFT JOIN (SELECT funder_id, max(nullif(country_code, '')) cc FROM {catalogue} GROUP BY funder_id) h "
            f"ON h.funder_id = try_element_at(a.funder_ids, 1) LEFT JOIN {companies(catalogue, ror)} co ON co.funder_id = try_element_at(a.funder_ids, 1))")


# How a reader maps a mention to its stored answer: the mention's staged name_key and its work's authors' countries; the latest
# answer that matches wins (one row per mention even when the owners' countries changed between nights).
READER_SQL = """
WITH wc AS (SELECT work_id, array_sort(collect_set(country_code)) cc FROM {author_countries} GROUP BY work_id),
m AS (SELECT m.mention_id, m.name_key, coalesce(wc.cc, array()) cc FROM {mentions} m LEFT JOIN wc ON wc.work_id = m.work_id)
SELECT m.mention_id, a.funder_ids, a.status, a.decider
FROM m JOIN {answers} a ON a.name_key = m.name_key AND """ + ctx_match("a", "m.cc") + """
QUALIFY row_number() OVER (PARTITION BY m.mention_id ORDER BY a.run_at DESC, a.context_key) = 1
"""


class SparkEnv:
    """SQL through a Spark session. guard(sql) may refuse a statement (dev runs: writes only to the dev schema)."""

    def __init__(self, spark, guard=None, log=print):
        self.spark, self.guard, self.log = spark, guard, log

    def sql(self, q):
        if self.guard:
            self.guard(q)
        return [r.asDict(recursive=True) for r in self.spark.sql(q).collect()]

    def execute(self, q):
        if self.guard:
            self.guard(q)
        self.spark.sql(q)

    def frame(self, q):
        """A read as a pandas frame (Arrow): the catalogue's embeddings are 150K x 512 floats, too many for Python lists."""
        if self.guard:
            self.guard(q)
        return self.spark.sql(q).toPandas()

    def temp_view(self, name, rows, schema):
        self.spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

    def exists(self, t):
        return self.spark.catalog.tableExists(t)


# ---------------------------------------------------------------------------------------------------------------------------
# inputs
# ---------------------------------------------------------------------------------------------------------------------------

def load_index(env, T, S):
    names = [(r["name_key"], r["raw_key"], r["funder_id"]) for r in env.sql(f"SELECT name_key, raw_key, funder_id FROM {T.names}")]
    funders = env.sql(f"""
WITH rr AS (SELECT lower(regexp_extract(id, '([0-9a-z]{{9}})$', 1)) rk,
                   max(try_element_at(filter(names, n -> array_contains(n.types, 'ror_display')), 1).value) ror_name,
                   bool_or(array_contains(types, 'company')) company FROM {T.ror} GROUP BY 1)
SELECT c.funder_id, f.display_name, f.alternate_titles other_names, c.country_code, c.ror_key, rr.ror_name, f.works_count,
  coalesce(rr.company, false) company
FROM {T.catalogue} c LEFT JOIN {T.funders_api} f ON f.id = c.funder_id LEFT JOIN rr ON rr.rk = c.ror_key""")
    lineage = [(r["funder_id"], r["ancestor_id"], r["depth"]) for r in env.sql(f"SELECT funder_id, ancestor_id, depth FROM {T.lineage}")]
    return Index(names, funders, lineage)


def load_holds(env, T):
    return {r["name_key"]: r["reason"] for r in env.sql(f"SELECT name_key, reason FROM {T.holds}")}


def load_name_table(env, T):
    """The reviewed name table: {raw name: {country or '*': funder}}."""
    out = defaultdict(dict)
    for r in env.sql(f"SELECT raw_key, country, funder_id FROM {T.name_table}"):
        out[D.raw_key(r["raw_key"])][r["country"]] = int(r["funder_id"])
    return dict(out)

def refresh_embeddings(env, T, per_pass=40000):
    """Embed the catalogue names the cache lacks (one rolling cache: a name is embedded once, ever)."""
    env.execute(f"CREATE TABLE IF NOT EXISTS {T.embeddings} (t STRING NOT NULL, e ARRAY<FLOAT>, model STRING, embedded_at TIMESTAMP)")
    missing = env.sql(f"SELECT count(*) n FROM (SELECT DISTINCT raw_key FROM {T.names}) n LEFT ANTI JOIN {T.embeddings} c ON c.t = n.raw_key")[0]["n"]
    passes = max(1, -(-missing // per_pass)) if missing else 0
    for p in range(passes):
        env.execute(f"""
MERGE INTO {T.embeddings} c USING (
  {E.embed_sql(f"(SELECT DISTINCT raw_key k, raw_key t FROM {T.names} n LEFT ANTI JOIN {T.embeddings} c ON c.t = n.raw_key WHERE pmod(xxhash64(raw_key), {passes}) = {p})")}
) s ON c.t = s.k
WHEN NOT MATCHED THEN INSERT (t, e, model, embedded_at) VALUES (s.k, CAST(s.e AS ARRAY<FLOAT>), '{E.EMBED_ENDPOINT}/{E.DIMS}', current_timestamp())""")
    return missing


def load_dense(env, T, ix):
    owners = defaultdict(set)
    for f, ns in ix.names_of.items():
        for n in ns:
            owners[n].add(f)
    df = env.frame(f"SELECT c.t, c.e FROM {T.embeddings} c WHERE c.t IN (SELECT raw_key FROM {T.names}) AND c.e IS NOT NULL")
    keep = [i for i, t in enumerate(df["t"]) if t in owners]
    vecs = [df["e"].iloc[i] for i in keep]
    return E.Dense([df["t"].iloc[i] for i in keep], E.np.stack([E.np.asarray(v, dtype=E.np.float32) for v in vecs]) if vecs else [], owners)


def embed_names(env, names):
    if not names:
        return []
    env.temp_view("fm_embed_q", [(str(i), n) for i, n in enumerate(names)], "k STRING, t STRING")
    got = {r["k"]: r["e"] for r in env.sql(E.embed_sql("fm_embed_q"))}
    return [got.get(str(i)) for i in range(len(names))]


# ---------------------------------------------------------------------------------------------------------------------------
# queue
# ---------------------------------------------------------------------------------------------------------------------------

def _group(ix, rows, holds=None, S=None, table=None):
    """rows: dicts (nk, name, cc, n, ids: {funder_id: count}, qid, tag_only) -> one item per (name key, context key), in queue
    order: items whose every row is tag_only last (TAG_LAST) and oldest found first, then most mentions first, ties in the night's turn(). Whether a name key is
    keyed by country is decided once, from its most-mentioned spelling, so "MOE" and "Moe" can't give one key both a '*' answer
    and country answers (review finding 2)."""
    spell = defaultdict(Counter)
    for r in rows:
        spell[r["nk"]][r["name"]] += r["n"]
    rep = {nk: c.most_common(1)[0][0] for nk, c in spell.items()}
    items = {}
    for r in rows:
        ctx, oc = D.context_key(ix, rep[r["nk"]], r["cc"], holds, S, table)
        it = items.setdefault((r["nk"], ctx), {"name_key": r["nk"], "context_key": ctx, "owner_countries": oc, "mode_name": rep[r["nk"]],
                                              "spell": Counter(), "cc": Counter(), "ids": Counter(), "mentions": 0, "qids": [], "ls": Counter(),
                                              "tag_only": True, "found": ""})
        it["tag_only"] = it["tag_only"] and bool(r.get("tag_only"))
        if r.get("found") and (not it["found"] or r["found"] < it["found"]):
            it["found"] = r["found"]
        it["spell"][r["name"]] += r["n"]
        if r.get("ls"):
            it["ls"][r["ls"]] += r["n"]
        it["cc"][tuple(r["cc"])] += r["n"]
        it["ids"].update(r.get("ids") or {})
        it["mentions"] += r["n"]
        if r.get("qid") is not None:
            it["qids"].append(r["qid"])
    out = []
    for it in items.values():
        it["name"] = it["spell"].most_common(1)[0][0]
        it["countries"] = list(it["cc"].most_common(1)[0][0])
        it["rule_ids"] = [f for f, _ in it["ids"].most_common(5)]
        it["also"] = it["ls"].most_common(1)[0][0] if it["ls"] else None     # the commonest list string (paper text only)
        out.append(it)
    day = night()
    return sorted(out, key=lambda x: (x["tag_only"], x["found"] if x["tag_only"] else "", -x["mentions"], turn(day, x["name_key"]),
                                      x["name_key"], x["context_key"]))


# A name found only as a PDF tag (openalex.pdf.funder_claims source 'pdf_tag', pdf-leg's finder) is asked after every other name:
# ~20K new tag names a night, 86% of their links from names already answered (pdf-leg, 4 Dec), so they must not take the turns
# of Crossref, DataCite, PubMed and paper-text names. Staging writes every claim as source 'fulltext', so the flag is read from
# the claims table by mention id.
TAG_LAST = "pdf_tag"


def night():
    """The UTC date of the run: the queue's tie order is fixed for a day (a restart asks in the same order) and changes nightly."""
    return time.strftime("%Y-%m-%d", time.gmtime())


def turn(day, name_key):
    """Names with as many mentions take turns at the head of the queue, a new order each night. Alphabetical ties meant the names
    from 'n' on waited while each night's new names from 'a' went first (4 Dec: 41,048 of 57,874 waiting mentions, most since 1 Dec)."""
    return hashlib.sha1(f"{day}|{name_key}".encode()).hexdigest()


def _drop_done(env, target, items):
    """Items already answered: the same (name key, context key, owners' countries), or a name key answered the other way ('*'
    against per country). A name first answered per country stays so; a re-sweep handles catalogue changes."""
    if not items or not env.exists(target):
        return items
    env.temp_view("fm_q_keys", sorted({(i["name_key"],) for i in items}), "name_key STRING")
    rows = env.sql(f"SELECT a.name_key, a.context_key, a.owner_countries FROM {target} a JOIN fm_q_keys q ON q.name_key = a.name_key")
    # a sentence answer ('s:' key) answers only the mentions carrying that signature: it never counts as a name-level answer
    done = {(r["name_key"], r["context_key"], tuple(r["owner_countries"] or ())) for r in rows if not SP.is_sentence_key(r["context_key"])}
    star = {nk for nk, ctx, _ in done if ctx == "*"}
    # an ABROAD item (a single owner's name for authors elsewhere) is asked beside the name's '*' answer, never blocked by it
    by_country = {nk for nk, ctx, _ in done if ctx != "*" and not ctx.startswith(D.ABROAD)}
    return [i for i in items if (i["name_key"], i["context_key"], tuple(i["owner_countries"])) not in done
            and (i["name_key"] not in star or i["context_key"].startswith(D.ABROAD))
            and not (i["context_key"] == "*" and i["name_key"] in by_country)]


def queue_nightly(env, T, ix, target, max_names, holds=None, S=None, table=None):
    """Printed names in the mentions table with no answer a reader would find, names found only as PDF tags last and oldest found
    first (the tagger drops a tag claim 3 days after it is found), most mentions first, ties in the night's turn(). Answered (name, countries) groups are dropped in SQL before the limit, so answered names
    never crowd out new ones (review finding 1), and tag-only groups sort last there too, so they never fill the limit."""
    S = S or D.Settings()
    cols = {r["col_name"] for r in env.sql(f"DESCRIBE {T.rules}") if r.get("col_name") and not r["col_name"].startswith("#")}
    weak = "res.resolution_path = 'acronym and country'" if "resolution_path" in cols and not S.acronym_and_country else "false"
    # call 2 off: the weak rule's answer is in funder_id and starts_funder_id (funder_resolver.sql, acronym = 1)
    rule = ", ".join(f"CASE WHEN {weak} THEN NULL ELSE res.{c} END" if c in ("funder_id", "starts_funder_id") else f"res.{c}"
                     for c in RULE_COLS if c in cols) or "CAST(NULL AS BIGINT)"
    ab = S.abroad_single_owner
    anti = (f"LEFT ANTI JOIN {answers_home(target, T.catalogue, T.ror) if ab else target} a ON a.name_key = g.nk AND {ctx_match('a', 'g.cc', ab)}"
            if env.exists(target) else "")
    has_ls = S.list_string and env.exists(T.context) and "list_string" in {
        r["col_name"] for r in env.sql(f"DESCRIBE {T.context}") if r.get("col_name")}
    ls, ls_join = (("nullif(trim(x.list_string), '')", f"LEFT JOIN {T.context} x ON x.mention_id = f.mention_id") if has_ls
                   else ("CAST(NULL AS STRING)", ""))
    has_tag = env.exists(T.claims) and "source" in {r["col_name"] for r in env.sql(f"DESCRIBE {T.claims}") if r.get("col_name")}
    tg, tf, tg_join = (("tg.mention_id IS NOT NULL", "tg.found", f"LEFT JOIN (SELECT mention_id, min(date(found_at)) found FROM {T.claims} "
                        f"WHERE source = '{TAG_LAST}' GROUP BY mention_id) tg ON tg.mention_id = f.mention_id")
                       if has_tag else ("false", "CAST(NULL AS DATE)", ""))
    groups = env.sql(f"""
WITH m AS (SELECT f.work_id, trim(f.funder_name) nm, f.name_key nk, {ls} ls, {tg} t, {tf} found FROM {T.mentions} f {ls_join} {tg_join}
           WHERE f.funder_name IS NOT NULL AND trim(f.funder_name) <> '' AND f.name_key IS NOT NULL AND f.name_key <> ''),
wc AS (SELECT a.work_id, array_sort(collect_set(a.country_code)) cc FROM {T.author_countries} a
       JOIN (SELECT DISTINCT work_id FROM m) w ON w.work_id = a.work_id GROUP BY a.work_id),
j AS (SELECT m.nk, m.nm, lower(m.nm) k, coalesce(wc.cc, array()) cc, m.ls, m.t, m.found FROM m LEFT JOIN wc ON wc.work_id = m.work_id),
g AS (SELECT k, max(nk) nk, cc, max(nm) nm, count(*) n, mode(ls) ls, bool_and(t) tag_only, min(found) found FROM j GROUP BY k, cc)
SELECT g.k, g.nk, g.cc, g.nm, g.n, g.ls, g.tag_only, g.found FROM g {anti}
ORDER BY g.tag_only, CASE WHEN g.tag_only THEN g.found END, g.n DESC, sha1(concat('{night()}|', g.nk)), g.k, g.cc LIMIT {int(max_names) * 3}""")
    if not groups:
        return []
    env.temp_view("fm_queue_keys", [(g["k"], list(g["cc"] or [])) for g in groups], "k STRING, cc ARRAY<STRING>")
    ids = defaultdict(dict)
    for r in env.sql(f"""
WITH m AS (SELECT mention_id, work_id, lower(trim(funder_name)) k FROM {T.mentions} WHERE lower(trim(funder_name)) IN (SELECT k FROM fm_queue_keys)),
wc AS (SELECT a.work_id, array_sort(collect_set(a.country_code)) cc FROM {T.author_countries} a
       JOIN (SELECT DISTINCT work_id FROM m) w ON w.work_id = a.work_id GROUP BY a.work_id),
j AS (SELECT m.mention_id, m.k, coalesce(wc.cc, array()) cc FROM m LEFT JOIN wc ON wc.work_id = m.work_id)
SELECT j.k, j.cc, x fid, count(*) c FROM j JOIN fm_queue_keys q ON q.k = j.k AND q.cc = j.cc
JOIN {T.rules} res ON res.mention_id = j.mention_id
LATERAL VIEW explode(filter(array({rule}), v -> v IS NOT NULL)) e AS x GROUP BY 1, 2, 3"""):
        ids[(r["k"], tuple(r["cc"] or ()))][int(r["fid"])] = int(r["c"])
    rows = [{"nk": g["nk"], "name": g["nm"], "cc": list(g["cc"] or []), "n": int(g["n"]), "ids": ids.get((g["k"], tuple(g["cc"] or ())), {}),
             "ls": g.get("ls"), "tag_only": bool(g.get("tag_only")), "found": str(g["found"]) if g.get("found") else ""} for g in groups]
    return _drop_done(env, target, _group(ix, rows, holds, S, table))[:int(max_names)]


def queue_from_table(env, T, ix, table, target, holds=None, S=None, name_table=None):
    """A given list: qid, name, countries, rule_ids (test sets). qid -> answer key goes to <target>_qkeys."""
    has_ls = S is not None and S.list_string and "list_string" in {r["col_name"] for r in env.sql(f"DESCRIBE {table}") if r.get("col_name")}
    rows = env.sql(f"SELECT qid, name, countries, rule_ids, {'list_string' if has_ls else 'CAST(NULL AS STRING) list_string'}, "
                   f"{T.name_key_fn}(trim(name)) nk FROM {table} WHERE trim(name) <> ''")
    rows = [{"nk": r["nk"] or "", "name": r["name"].strip(), "cc": sorted(r["countries"] or []), "n": 1, "qid": r["qid"],
             "ids": {int(x): 1 for x in (r["rule_ids"] or [])}, "ls": r.get("list_string")} for r in rows]
    items = _group(ix, [r for r in rows if r["nk"]], holds, S, name_table)
    keys = [(q, i["name_key"], i["context_key"]) for i in items for q in i["qids"]]
    if keys:
        env.execute(f"CREATE TABLE IF NOT EXISTS {target}_qkeys (qid STRING, name_key STRING, context_key STRING)")
        env.temp_view("fm_qkeys", keys, "qid STRING, name_key STRING, context_key STRING")
        env.execute(f"MERGE INTO {target}_qkeys t USING fm_qkeys s ON t.qid = s.qid WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    return _drop_done(env, target, items)


# ---------------------------------------------------------------------------------------------------------------------------
# the sentence picker (sentence.py; final.py step 1c): paper text only, a bounded key per (name key, signature)
# ---------------------------------------------------------------------------------------------------------------------------

SIGNATURE_SCHEMA = ("mention_id STRING, source STRING, work_id BIGINT, name_key STRING, name STRING, list_string STRING, "
                    "context_key STRING, owner_countries ARRAY<STRING>")


SIG_BUCKETS = 256             # the input is split by hash of mention id; the driver holds one batch of buckets at a time
SIG_BATCH = 25000             # rows a batch (~0.7 KB each in the driver, measured: ~20 MB)
SIG_MAX_ROWS = 1000000        # ~40x a night's 25,809 (30 Nov); more is a re-parse wave, not a night: stop and say so


def build_signatures(env, T, ix, S, log=print):
    """Rebuild funder_mention_signature from tonight's mentions: one row per mention that is source 'fulltext', has a
    funder_mention_context row with a sentence, carries a name (or list string) two or more funders own, and whose sentence
    gives a signature. Every other mention gets no row, so final.py reads its name-level answer as before. A mention with a
    grant number keeps its key: in final.py the number owner (step 1b) goes first, and where it declines, the key answers. Those candidates are written once to <signature>_input, keyed in the driver a batch of hash buckets at a
    time (at most ~SIG_BATCH rows held), into <signature>_build, which then replaces the table whole (restart-safe: a failed run
    leaves last night's table). Over SIG_MAX_ROWS candidates it raises before keying anything. -> rows written."""
    inp, build = T.signature + "_input", T.signature + "_build"
    env.execute(f"CREATE OR REPLACE TABLE {build} ({SIGNATURE_SCHEMA}, built_at TIMESTAMP)")
    n_rows = 0
    if env.exists(T.context):
        has_ls = S.list_string and "list_string" in {r["col_name"] for r in env.sql(f"DESCRIBE {T.context}") if r.get("col_name")}
        ls = "coalesce(trim(x.list_string), '')" if has_ls else "''"
        base = (f"FROM {T.mentions} f JOIN {T.context} x ON x.mention_id = f.mention_id WHERE f.source = 'fulltext' AND "
                f"f.name_key IS NOT NULL AND f.name_key <> '' AND trim(coalesce(f.funder_name, '')) <> '' AND trim(coalesce(x.sentence, '')) <> ''")
        names = env.sql(f"SELECT DISTINCT trim(f.funder_name) nm, {ls} ls {base}")
        shared = [(r["nm"], r["ls"]) for r in names if len(SP.owners(ix, r["nm"], r["ls"] or None)) >= 2]
        if shared:
            env.temp_view("fm_sig_names", shared, "nm STRING, ls STRING")
            # the authors' countries ride along: they are the key's third part (the picker's prompt shows them)
            env.execute(f"""CREATE OR REPLACE TABLE {inp} AS
SELECT f.mention_id, f.work_id, f.name_key, trim(f.funder_name) nm, {ls} ls, x.sentence, coalesce(wc.cc, array()) cc,
  pmod(xxhash64(f.mention_id), {SIG_BUCKETS}) part
{base.replace(" WHERE ", f" LEFT JOIN (SELECT work_id, array_sort(collect_set(country_code)) cc FROM {T.author_countries} GROUP BY work_id) wc ON wc.work_id = f.work_id WHERE ", 1)}
  AND (trim(f.funder_name), {ls}) IN (SELECT nm, ls FROM fm_sig_names)""")
            parts = sorted((int(r["part"]), int(r["n"])) for r in env.sql(f"SELECT part, count(*) n FROM {inp} GROUP BY part"))
            total = sum(n for _, n in parts)
            if total > SIG_MAX_ROWS:
                raise RuntimeError(f"sentence picker: {total:,} paper-text mentions to key tonight (limit {SIG_MAX_ROWS:,}, a night is ~26K): "
                                   f"a re-parse wave; run it as a priced backfill, or set sentence_picker=false for this run")
            batches, cur, size = [], [], 0
            for p, n in parts:
                if cur and size + n > SIG_BATCH:
                    batches.append(cur)
                    cur, size = [], 0
                cur.append(p)
                size += n
            if cur:
                batches.append(cur)
            for ps in batches:
                rows, memo = [], {}
                for r in env.sql(f"SELECT mention_id, work_id, name_key, nm, ls, sentence, cc FROM {inp} WHERE part IN ({', '.join(map(str, ps))})"):
                    k = (r["nm"], r["ls"], r["sentence"], tuple(r["cc"] or ()))
                    if k not in memo:
                        own = SP.owners(ix, r["nm"], r["ls"] or None)
                        memo[k] = (SP.signature(ix, r["nm"], r["sentence"], r["ls"] or None, list(r["cc"] or ())),
                                   sorted({ix.country(f) for f in own} - {None}))
                    sig, oc = memo[k]
                    if sig:
                        rows.append((r["mention_id"], "fulltext", r["work_id"], r["name_key"], r["nm"], r["ls"] or None, sig, oc))
                if rows:
                    env.temp_view("fm_signature", rows, SIGNATURE_SCHEMA)
                    env.execute(f"INSERT INTO {build} SELECT *, current_timestamp() AS built_at FROM fm_signature")
                n_rows += len(rows)
            log(f"sentence keys: {total:,} candidates in {len(batches):,} batches")
    env.execute(f"CREATE OR REPLACE TABLE {T.signature} AS SELECT * FROM {build}")
    log(f"sentence keys: {n_rows:,} mentions keyed")
    return n_rows


def queue_sentences(env, T, target, max_names):
    """(name key, 's:' key, owners' countries) groups in funder_mention_signature with no stored answer of exactly that key,
    most mentions first; each with its representative mention (the smallest mention id: deterministic), that mention's
    sentence, title and authors' countries, for the prompt."""
    anti = (f"LEFT ANTI JOIN {target} a ON a.name_key = g.name_key AND a.context_key = g.context_key AND "
            f"a.owner_countries = g.owner_countries") if env.exists(target) else ""
    groups = env.sql(f"""
WITH g AS (SELECT name_key, context_key, owner_countries, count(*) n, min(mention_id) rep FROM {T.signature}
           GROUP BY name_key, context_key, owner_countries)
SELECT g.name_key, g.context_key, g.owner_countries, g.n, g.rep FROM g {anti}
ORDER BY g.n DESC, g.name_key, g.context_key LIMIT {int(max_names)}""")
    if not groups:
        return []
    env.temp_view("fm_sq_rep", [(g["rep"],) for g in groups], "mention_id STRING")
    rep = {r["mention_id"]: r for r in env.sql(f"""
WITH r AS (SELECT s.mention_id, s.work_id, s.name, s.list_string FROM {T.signature} s JOIN fm_sq_rep q ON q.mention_id = s.mention_id),
wc AS (SELECT a.work_id, array_sort(collect_set(a.country_code)) cc FROM {T.author_countries} a
       JOIN (SELECT DISTINCT work_id FROM r) w ON w.work_id = a.work_id GROUP BY a.work_id)
SELECT r.mention_id, r.name, r.list_string, x.sentence, t.title, wc.cc FROM r JOIN {T.context} x ON x.mention_id = r.mention_id
LEFT JOIN (SELECT id, title FROM {T.works} WHERE id IN (SELECT work_id FROM r)) t ON t.id = r.work_id LEFT JOIN wc ON wc.work_id = r.work_id""")}
    out = []
    for g in groups:
        r = rep.get(g["rep"])
        if r is None:
            continue
        out.append({"name_key": g["name_key"], "context_key": g["context_key"], "owner_countries": list(g["owner_countries"] or []),
                    "name": r["name"], "also": r["list_string"], "countries": sorted(r["cc"] or []), "title": r["title"],
                    "sentence": r["sentence"], "mentions": int(g["n"])})
    return out


def sentence_version(S):
    return f"s1/{D.LLM_ENDPOINT}/{SP.PICK_VERSION}/{S.tag()}"


def run_sentences(env, T, S, ix, target, att, tier, max_names, deadline, llm_batch, llm_parallel, max_usd, spent, llm_s,
                  log=print):
    """The picker's night: rebuild the keys, ask each new key once (the picker sees the representative sentence and the owners'
    cards), store one row per key with context_key 's:...'. The same backing check as any LLM pick; failed or unread replies get no
    row and are asked again, at most MAX_ATTEMPTS times. -> (totals, spent, llm_s)."""
    totals = Counter()
    build_signatures(env, T, ix, S, log)
    items = queue_sentences(env, T, target, max_names)
    mv = sentence_version(S)
    log(f"sentence queue: {len(items):,} keys to answer -> {target}; matcher_version {mv}")
    asks = []
    for it in items:
        also = it["also"] if S.list_string else None
        cands = SP.pick_cands(ix, SP.owners(ix, it["name"], also), it["countries"])
        asks.append((it, cands, SP.pick_prompt(ix, it["name"], it["countries"], it["title"], it["sentence"], cands)))
    tried = _attempts(env, att, [(a[0]["name_key"], a[0]["context_key"], tuple(a[0]["owner_countries"])) for a in asks])
    row = lambda it, ids, st, dec, cands, why, llm=None: (it["name_key"], it["context_key"], it["name"], it["countries"], it["owner_countries"],
                                                         [int(x) for x in ids], st, dec, [int(x) for x in cands], why, it["mentions"], tier, mv,
                                                         [int(x) for x in llm] if llm is not None else None)
    for b0 in range(0, len(asks), llm_batch):
        B = asks[b0:b0 + llm_batch]
        est = D.estimate_usd([p for _, _, p in B])
        why = ("spend" if spent + est > max_usd else "the sentence phase's LLM minutes" if llm_s / 60 >= deadline[0]
               else "max_minutes" if time.time() >= deadline[1] else None)
        if why:
            totals["sentence_cut"] += len(asks) - b0
            log(f"  sentence: stop ({why}: spent ${spent:.2f} of {max_usd}, {llm_s / 60:.1f} of {deadline[0]:.0f} LLM min); "
                f"{len(asks) - b0:,} keys wait for the next night")
            break
        t = time.time()
        got = ask_llm(env, [(str(k), p) for k, (_, _, p) in enumerate(B)], llm_parallel)
        llm_s += time.time() - t
        spent += D.estimate_usd([p for _, _, p in B], sum(len(got.get(str(k), (None,))[0] or "") for k in range(len(B))))
        rows, failed = [], []
        for k, (it, cands, _) in enumerate(B):
            reply, err = got.get(str(k), (None, "no row"))
            st, ids, why = D.parse(reply, cands) if not err else ("error", [], "")
            if ids:
                ids = D.collapse(ix, ids)
                st = "match" if len(ids) == 1 else st
            if st in ("error", "unparsed"):
                totals["sentence_" + st] += 1
                key = (it["name_key"], it["context_key"], tuple(it["owner_countries"]))
                n = tried.get(key, 0) + 1
                if n >= MAX_ATTEMPTS:
                    rows.append(row(it, [], st, "llm_failed", cands, (err or reply or "")[:200]))
                else:
                    failed.append((it["name_key"], it["context_key"], it["owner_countries"], n, (err or reply or "")[:500]))
                continue
            also = it["also"] if S.list_string else None
            backed = [i for i in ids if D.supported(ix, it["name"], it["countries"], [], [i], also)] if S.llm_needs_support else ids
            if ids and not backed:
                rows.append(row(it, [], st, "held_unsupported", cands, why, ids))
            else:
                rows.append(row(it, backed, st, "sentence", cands, why, ids))
        for r in rows:
            totals["sentence:" + (r[6] if r[7] == "sentence" else r[7])] += 1
        if failed:
            env.temp_view("fm_attempts", failed, "name_key STRING, context_key STRING, owner_countries ARRAY<STRING>, n INT, last_error STRING")
            env.execute(f"""MERGE INTO {att} t USING fm_attempts s
ON t.name_key = s.name_key AND t.context_key = s.context_key AND t.owner_countries = s.owner_countries
WHEN MATCHED THEN UPDATE SET n = s.n, last_error = s.last_error, last_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (name_key, context_key, owner_countries, n, last_error, last_at) VALUES (s.name_key, s.context_key, s.owner_countries, s.n, s.last_error, current_timestamp())""")
        if rows:
            env.temp_view("fm_chunk", rows, CHUNK_SCHEMA)
            env.execute(f"""MERGE INTO {target} t USING (SELECT *, current_timestamp() AS run_at FROM fm_chunk) s
ON t.name_key = s.name_key AND t.context_key = s.context_key AND t.owner_countries = s.owner_countries WHEN NOT MATCHED THEN INSERT *""")
        log(f"  sentence: {len(B):,} keys in {time.time() - t:.0f}s; ${spent:.2f} so far (estimate); {dict(totals)}")
    return totals, spent, llm_s


# ---------------------------------------------------------------------------------------------------------------------------
# the run
# ---------------------------------------------------------------------------------------------------------------------------

def ask_llm(env, prompts, parallel):
    """[(key, prompt)] -> {key: (reply or None, error or None)}; one ai_query pass."""
    env.temp_view("fm_prompts", prompts, "k STRING, prompt STRING")
    rows = env.sql(f"""SELECT k, r.result reply, r.errorMessage err FROM (
  SELECT /*+ REPARTITION({int(parallel)}) */ k, ai_query('{D.LLM_ENDPOINT}', prompt, modelParameters => named_struct('max_tokens', 2000),
         failOnError => false) r FROM fm_prompts)""")
    return {r["k"]: (r["reply"], r["err"]) for r in rows}


def version(S):
    # the prompt as this run writes it (shared_prior off: call 3's line, so the hash is the one before the switch existed)
    sha = hashlib.sha256((D.HEAD.replace("{country}", D.COUNTRY[S.shared_prior]) + D.PROGRAMME[True] + D.PROGRAMME[False]).encode()).hexdigest()[:8]
    return f"v1/{D.LLM_ENDPOINT}/{sha}/{S.tag()}"


def _attempts(env, att, keys):
    """Failed asks so far per (name key, context key, owners' countries)."""
    if not keys or not env.exists(att):
        return {}
    env.temp_view("fm_att_keys", sorted({(k[0],) for k in keys}), "name_key STRING")
    return {(r["name_key"], r["context_key"], tuple(r["owner_countries"] or ())): int(r["n"]) for r in env.sql(
        f"SELECT a.name_key, a.context_key, a.owner_countries, a.n FROM {att} a JOIN fm_att_keys k ON k.name_key = a.name_key")}


def run(env, T, S, max_names=60000, max_minutes=40.0, chunk=2000, llm_batch=1000, llm_parallel=64, max_usd=25.0,
        llm_deadline_min=30.0, dry_run=False, queue_table="", target_table="", tier="nightly", refresh_cache=None,
        sentence_reserve_min=10.0, log=print):
    """Order, with the sentence picker on (not for a test list): the sentence keys are built and asked first, for at most
    sentence_reserve_min minutes of LLM time (fewer when fewer keys wait, none when none wait), then the name-level asks run
    with all the time left to max_minutes. The keys need only the Index, the context rows, the authors' countries and the
    number-owner inputs, never the night's name-level answers, so nothing waits on the order (pdf-leg's run 3, 30 Nov: with
    the keys last, 15,689 name-level asks used the whole 45 minutes and all 1,473 keys waited a night)."""
    t0 = time.time()
    target = T.answers + "_dryrun" if dry_run else T.answers
    if queue_table:
        assert target_table and target_table != T.answers, "queue_table needs a target_table other than the answers table"
        target = target_table
    att = target + "_attempts"
    ix = load_index(env, T, S)
    holds = load_holds(env, T) if S.reviewed_holds else {}
    table = load_name_table(env, T)
    log(f"index: {len(ix.f):,} funders, {sum(len(v) for v in ix.names_of.values()):,} names; holds {len(holds):,}; name table {len(table):,} names")
    # a dry run or a test list never writes the shared embedding cache unless told to (review finding 12)
    if refresh_cache if refresh_cache is not None else not (dry_run or queue_table):
        log(f"embeddings: {refresh_embeddings(env, T):,} catalogue names embedded this run")
    dense = load_dense(env, T, ix)
    log(f"dense: {len(dense.texts):,} names in memory")
    env.execute(ANSWERS_DDL.format(t=target))
    env.execute(f"CREATE TABLE IF NOT EXISTS {att} (name_key STRING, context_key STRING, owner_countries ARRAY<STRING>, n INT, "
                f"last_error STRING, last_at TIMESTAMP)")
    if dry_run and not queue_table:
        env.execute(f"TRUNCATE TABLE {target}")
    totals, spent, llm_s = Counter(), 0.0, 0.0
    # the sentence picker first (paper text with a context row only): its keys are known before any name-level ask
    if S.sentence_picker and not queue_table:
        TS = dataclasses.replace(T, signature=T.signature + "_dryrun") if dry_run else T     # a dry run writes no live table
        st, spent, _ = run_sentences(env, TS, S, ix, target, att, tier, max_names, (float(sentence_reserve_min), t0 + max_minutes * 60),
                                     llm_batch, llm_parallel, max_usd, spent, 0.0, log=log)
        totals.update(st)
    items = (queue_from_table(env, T, ix, queue_table, target, holds, S, table) if queue_table
             else queue_nightly(env, T, ix, target, max_names, holds, S, table))
    mv = version(S)
    log(f"queue: {len(items):,} names (with context) to answer -> {target}; matcher_version {mv}")
    for c0 in range(0, len(items), chunk):
        if (time.time() - t0) / 60 >= max_minutes:
            log(f"stop: max_minutes {max_minutes:.0f}; {len(items) - c0:,} names wait for the next night")
            totals["cut_by_time"] += len(items) - c0
            break
        C = items[c0:c0 + chunk]
        rows, pending, asks, failed = [], [], [], []
        row = lambda it, ids, st, dec, cands, why, llm=None: (it["name_key"], it["context_key"], it["name"], it["countries"], it["owner_countries"],
                                                             [int(x) for x in ids], st, dec, [int(x) for x in cands], why, it["mentions"], tier, mv,
                                                             [int(x) for x in llm] if llm is not None else None)
        for it in C:
            kind, ids, decider = D.route(ix, it["mode_name"], it["countries"], holds, S, table)
            if kind != "llm":
                rows.append(row(it, ids, "match" if ids else "held", decider, ids, None))
            else:
                pending.append(it)
        # embed only the names bound for the LLM, and only while the budget and deadline allow (review finding 9)
        if pending and (spent >= max_usd or llm_s / 60 >= llm_deadline_min):
            totals["cut_by_budget"] += len(pending)
            pending = []
        if pending and not dense.texts:
            log(f"  !!! no catalogue embeddings loaded: {len(pending):,} names wait for the next night")
            totals["no_dense_index"] += len(pending)
            pending = []
        for it, q in zip(pending, embed_names(env, [i["name"] for i in pending])):
            if q is None:                    # a failed embedding is retried next night, never stored as "none" (finding 3)
                totals["embed_failed"] += 1
                continue
            cands = D.candidates(ix, it["name"], it["countries"], it["rule_ids"], dense.topk(q, 10), S, it.get("also"))
            if not cands:
                rows.append(row(it, [], "none", "no_candidates", [], None))
                continue
            asks.append((it, cands, D.prompt(ix, it["name"], it["countries"], cands, S)))
        tried = _attempts(env, att, [(a[0]["name_key"], a[0]["context_key"], tuple(a[0]["owner_countries"])) for a in asks])
        for b0 in range(0, len(asks), llm_batch):
            B = asks[b0:b0 + llm_batch]
            est = D.estimate_usd([p for _, _, p in B])
            if spent + est > max_usd or llm_s / 60 >= llm_deadline_min:
                totals["cut_by_budget"] += len(asks) - b0
                log(f"  llm: stop (spent ${spent:.2f} of max_usd {max_usd}, {llm_s / 60:.1f} of {llm_deadline_min} min); "
                    f"{len(asks) - b0:,} names wait for the next night")
                break
            t = time.time()
            got = ask_llm(env, [(str(k), p) for k, (_, _, p) in enumerate(B)], llm_parallel)
            llm_s += time.time() - t
            spent += D.estimate_usd([p for _, _, p in B], sum(len(got.get(str(k), (None,))[0] or "") for k in range(len(B))))
            for k, (it, cands, _) in enumerate(B):
                reply, err = got.get(str(k), (None, "no row"))
                st, ids, why = D.parse(reply, cands) if not err else ("error", [], "")
                if ids:
                    ids = D.collapse(ix, ids)              # a body and its own unit: the unit
                    st = "match" if len(ids) == 1 else st
                if st in ("error", "unparsed"):
                    totals["llm_" + st] += 1
                    if totals["llm_" + st] <= 3:
                        log(f"    {st}: {it['name'][:60]!r} -> {(err or reply or '')[:300]!r}")
                    key = (it["name_key"], it["context_key"], tuple(it["owner_countries"]))
                    n = tried.get(key, 0) + 1
                    if n >= MAX_ATTEMPTS:        # stop asking: stored as no answer (review finding 1)
                        rows.append(row(it, [], st, "llm_failed", cands, (err or reply or "")[:200]))
                    else:
                        failed.append((it["name_key"], it["context_key"], it["owner_countries"], n, (err or reply or "")[:500]))
                    continue
                also = it.get("also") if S.list_string else None
                backed = [i for i in ids if D.supported(ix, it["name"], it["countries"], it["rule_ids"], [i], also)] if S.llm_needs_support else ids
                if ids and not backed:
                    rows.append(row(it, [], st, "held_unsupported", cands, why, ids))      # the pick is kept, not served
                else:   # only the backed funders are served (an unbacked one listed first must not be the one served)
                    rows.append(row(it, backed, st if len(backed) > 1 or not ids else ("match" if ids else st), "llm", cands, why, ids))
            log(f"  llm: {len(B):,} names in {time.time() - t:.0f}s; ${spent:.2f} so far (estimate)")
        for r in rows:
            totals[r[7]] += 1
        if failed:
            env.temp_view("fm_attempts", failed, "name_key STRING, context_key STRING, owner_countries ARRAY<STRING>, n INT, last_error STRING")
            env.execute(f"""MERGE INTO {att} t USING fm_attempts s
ON t.name_key = s.name_key AND t.context_key = s.context_key AND t.owner_countries = s.owner_countries
WHEN MATCHED THEN UPDATE SET n = s.n, last_error = s.last_error, last_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (name_key, context_key, owner_countries, n, last_error, last_at) VALUES (s.name_key, s.context_key, s.owner_countries, s.n, s.last_error, current_timestamp())""")
        if rows:
            env.temp_view("fm_chunk", rows, CHUNK_SCHEMA)
            env.execute(f"""MERGE INTO {target} t USING (SELECT *, current_timestamp() AS run_at FROM fm_chunk) s
ON t.name_key = s.name_key AND t.context_key = s.context_key AND t.owner_countries = s.owner_countries WHEN NOT MATCHED THEN INSERT *""")
        log(f"chunk {c0 // chunk}: wrote {len(rows):,}; totals {dict(totals)}")
    totals["usd_estimate"] = round(spent, 2)
    totals["minutes"] = round((time.time() - t0) / 60, 1)
    log(f"done: {dict(totals)}")
    return totals


def write_final(env, T, dry_run=False, number_owner=True, sentence_picker=False, list_string=True, claim_verdicts=True, since=None,
                log=print, abroad_single_owner=False):
    """Each mention's final answer for the readers (final.py): the rules, the matcher's stored answers, the precedence. Runs
    even when the matcher's run failed (the notebook calls it in a finally), so a failure means the rules' answers for names
    not yet answered, never last night's table. Checks: one row per mention, the same mentions as the rules. list_string: the
    number owner also looks under the owners of a paper-text name's keep-list string (funder_mention_context). claim_verdicts
    (step 1d): paper-text claims on a shared name first found on or after `since` read their verdict (claims.py's job, which
    runs after this statement: a claim's first night writes it pending)."""
    from .final import final_sql
    target, answers = (T.final + "_dryrun", T.answers + "_dryrun") if dry_run else (T.final, T.answers)
    env.execute(ANSWERS_DDL.format(t=answers))
    sigt = T.signature + "_dryrun" if dry_run else T.signature
    sig = sigt if sentence_picker and env.exists(sigt) else None
    ctx = T.context if list_string and env.exists(T.context) and "list_string" in {
        r["col_name"] for r in env.sql(f"DESCRIBE {T.context}") if r.get("col_name")} else None
    cv = {}
    if claim_verdicts and (ctx is None or not env.exists(T.claims)):
        log(f"  claim verdicts: no paper-text claims staged ({T.context} with list_string, {T.claims}); step 1d not written")
    elif claim_verdicts:
        # the table is created at the verdicts job's first run, not here: until then every in-scope claim has no verdict (pending)
        from .claims import NO_VERDICTS, SINCE
        cv = dict(claim_verdicts=True, verdicts=T.verdicts if env.exists(T.verdicts) else NO_VERDICTS, claims=T.claims,
                  since=since or SINCE, keep_list=T.keep_list if env.exists(T.keep_list) else None)
    env.execute(final_sql(T.rules, T.mentions, T.author_countries, answers, target, T.catalogue, T.numbers, T.names, T.registry,
                          number_owner=number_owner, signature=sig, sentence_picker=sentence_picker, context=ctx,
                          name_key_fn=T.name_key_fn, lineage=T.lineage, abroad_single_owner=abroad_single_owner, ror=T.ror,
                          authorships=T.authorships, **cv))
    c = env.sql(f"""SELECT (SELECT count(*) FROM {target}) n, (SELECT count(DISTINCT mention_id) FROM {target}) u,
  (SELECT count(*) FROM {T.rules}) r""")[0]
    assert c["n"] == c["u"] == c["r"], f"final answers: {c} (one row per mention, as many as the rules)"
    for r in env.sql(f"""SELECT source, CASE WHEN resolution_path LIKE 'matcher %' THEN 'matcher' WHEN resolution_path IN ('ROR', 'grant DOI')
  THEN resolution_path WHEN resolution_path IS NULL THEN 'none' ELSE 'rules (not yet asked)' END how, count(*) mentions,
  count_if(funder_id IS NOT NULL) answered FROM {target} GROUP BY 1, 2 ORDER BY 1, 3 DESC"""):
        log(f"  final {r['source']}: {r['how']}: {r['mentions']:,} mentions, {r['answered']:,} answered")
    return c
