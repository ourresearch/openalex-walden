"""The new affiliation matcher on one night's new strings (oxjob #1386).

Same generators, pool, Jev question and chooser as the benchmark (oxjobs #1363 `work/`: rstudy_gen.py,
modal_dense.py, decider_pilot.py, decider.py), so a string gets the answer the scoreboard scored:

    retrieve:  lex2 (lexical + acronyms) top 10 ∪ ES neighbour top 5 ∪ dense-chunks top 10 ∪ stored TF top 5
    decide:    the no-Jev chooser first (no model calls); then Jev names_this_institution per (string, candidate)
               for the strings it is unsure about, most unsure first, until a deadline
    choose:    frozen chooser (GBT over 15 features) keeps ids with p >= t

This is #1363's hybrid (EXPLORE § 15, `hybrid.py`): a string is unsure when some candidate's no-Jev p is in
(b, 1 - b). Test v1 high-confidence, exact set: no Jev 82.4%; b = 0.05 sends 62.9% of strings to Jev and gets 89.9%;
b = 0.10, 49.8% -> 89.6%; Jev on everything 89.8%; production 73.2%. Strings the deadline cuts keep the no-Jev answer
(`decider` column says which).
"""
import gzip
import json
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import requests

from .decider import POOL, Decider, Features, pool
from .retrieve import Index

# ---------------------------------------------------------------------------
# Inputs built from walden tables (same fields as #1363 pull.py)
# ---------------------------------------------------------------------------

CARDS_SQL = """
SELECT i.id, i.ror, i.display_name, i.type, i.status, i.works_count,
       to_json(i.display_name_acronyms) AS display_name_acronyms,
       to_json(i.display_name_alternatives) AS display_name_alternatives, to_json(i.geo) AS geo,
       to_json(transform(r.names, n -> named_struct('v', n.value, 'lang', n.lang, 't', n.types))) AS ror_names
FROM openalex.institutions.institutions_api i
LEFT JOIN openalex.institutions.ror r ON r.id = i.ror
"""


def write_cards(spark, path, counts_from=None):
    """Live cards. `counts_from` (a frozen cards file): institutions it has keep its works_count, so the chooser's
    works-count feature stays where decider v1.1 was trained; new institutions take their live count (oxjob #1393:
    after the swap, live counts cost 0.4 pt exact on test v2, e.g. Paris Cité's direct count fell 68%)."""
    frozen = {}
    if counts_from:
        with gzip.open(counts_from, "rt") as f:
            for line in f:
                d = json.loads(line)
                frozen[str(d["id"])] = d.get("works_count")
    n = 0
    with gzip.open(path, "wt") as f:
        for r in spark.sql(CARDS_SQL).toLocalIterator():
            d = r.asDict()
            d["id"] = str(d["id"])
            if d["id"] in frozen:
                d["works_count"] = frozen[d["id"]]
            f.write(json.dumps(d) + "\n")
            n += 1
    return n


def write_lineage(spark, path):
    """{id, lineage} for institutions with an ancestor, like #1363 data/lineage.jsonl.gz (22,545 rows then; the
    table has 23,114 on 2026-09-27). institution_ancestors.lineage_ids holds only the ancestors; Features drops the
    id itself either way."""
    n = 0
    with gzip.open(path, "wt") as f:
        for r in spark.sql("""SELECT institution_id AS id, lineage_ids AS lineage
                              FROM openalex.institutions.institution_ancestors
                              WHERE size(lineage_ids) > 0""").toLocalIterator():
            f.write(json.dumps({"id": int(r.id), "lineage": [int(r.id)] + [int(x) for x in r.lineage]}) + "\n")
            n += 1
    return n


ROR_REL_SQL = """
WITH r AS (SELECT id, relationships FROM openalex.institutions.ror),
     m AS (SELECT ror, id AS oa FROM openalex.institutions.institutions_api WHERE ror IS NOT NULL),
     e AS (SELECT r.id AS ror, lower(rel.type) AS type, rel.id AS other FROM r LATERAL VIEW explode(relationships) x AS rel)
SELECT a.oa AS id, e.type, collect_set(b.oa) AS ids
FROM e JOIN m a ON a.ror = e.ror JOIN m b ON b.ror = e.other
WHERE e.type IN ('parent', 'child', 'related')
GROUP BY a.oa, e.type
"""


def write_ror_rel(spark, path):
    """{id, parent, child, related} between OpenAlex ids from each record's row in ror (one per record), like #1363
    data/ror_rel.jsonl.gz (decider v1.1's ROR features; 31,927 ids, 69,745 edges on 27 Sep). oxjob #1393: live cards
    need live relationships, or a new record gets none."""
    rel = {}
    for r in spark.sql(ROR_REL_SQL).toLocalIterator():
        rel.setdefault(int(r.id), {})[r.type] = sorted(int(x) for x in r.ids)
    with gzip.open(path, "wt") as f:
        for i, d in rel.items():
            f.write(json.dumps({"id": i, **d}) + "\n")
    return len(rel)


# decider_mode student_v2 (oxjob #2948): cardlib's institution records, one row per institution with its OpenAlex
# lineage and associated institutions (ROR parent / child / related), as #1832 step4/pull_inst.py and #2948's A/B
# built them. cardlib reads id, display_name, works_count, lineage and assoc.
INST_ALL_SQL = """
SELECT CAST(i.id AS STRING) id, i.display_name, i.works_count,
       to_json(transform(i.lineage, l -> CAST(regexp_extract(l, 'I([0-9]+)$', 1) AS BIGINT))) AS lineage,
       to_json(transform(i.associated_institutions, a -> named_struct(
           'id', CAST(regexp_extract(a.id, 'I([0-9]+)$', 1) AS BIGINT), 'rel', a.relationship))) AS assoc
FROM openalex.institutions.institutions_api i
"""


def write_inst_all(spark, path):
    n = 0
    with gzip.open(path, "wt") as f:
        for r in spark.sql(INST_ALL_SQL).toLocalIterator():
            f.write(json.dumps(r.asDict()) + "\n")
            n += 1
    return n


def names_for_dense(ix):
    """#1363 rstudy_prep.py: every name variant as "name, city, country"."""
    out = []
    for iid, d in ix.inst.items():
        place = ", ".join(x for x in (d["city"], d["country"]) if x)
        for n in dict.fromkeys([d["name"]] + d["alts"]):
            out.append((iid, f"{n}, {place}" if place else n))
    return out


# ---------------------------------------------------------------------------
# Generators (each returns ids in rank order, as in #1363 cands_<gen>.jsonl)
# ---------------------------------------------------------------------------

_IX = None


def _init_worker(cards_path):
    global _IX
    _IX = Index(cards_path)


def lex2(s):
    """#1363 rstudy_gen.py lex2: lexical top 100 + acronyms (per 10) at 0.4."""
    seen = dict(_IX.lexical(s, k=100))
    for iid in _IX.acronyms(s, per=10):
        seen.setdefault(iid, 0.4)
    return [i for i, _ in sorted(seen.items(), key=lambda x: -x[1])][:100]


def neighbour_hits_all(strings, es_url, threads=32):
    """#1363 rstudy_gen.py neighbour: ES raw-affiliation-strings-v3, 30 nearest other strings with works. Per string
    [(neighbour string, weight (score/top)^4, its institution_ids_final)], [] with no hits, None if ES failed after retries."""
    url = es_url.rstrip("/") + "/raw-affiliation-strings-v3/_search"
    S = requests.Session()

    def one(s):
        body = {"size": 30, "_source": ["raw_affiliation_string", "institution_ids_final", "works_count"],
                "query": {"bool": {"must": {"match": {"raw_affiliation_string": s[:1000]}},
                                   "must_not": {"term": {"raw_affiliation_string.keyword": s}},
                                   "filter": {"range": {"works_count": {"gt": 0}}}}}}
        for a in range(5):
            try:
                r = S.post(url, json=body, timeout=60)
                r.raise_for_status()
                hits = r.json()["hits"]["hits"]
                break
            except Exception:
                time.sleep(2 ** a)
        else:
            return None
        if not hits:
            return []
        top = hits[0]["_score"]
        return [(h["_source"].get("raw_affiliation_string"), (h["_score"] / top) ** 4,
                 h["_source"].get("institution_ids_final") or []) for h in hits]

    with ThreadPoolExecutor(threads) as ex:
        return list(ex.map(one, strings))


def vote(hits, ids_of=None):
    """Neighbour votes -> the top 100 ids by summed weight. ids_of maps a neighbour string to the ids it votes instead
    of its institution_ids_final (#1386 charter NOW row 7: the pre-swap ids the chooser was trained on)."""
    sc = defaultdict(float)
    for n, w, ids in hits:
        for i in (ids_of[n] if ids_of and n in ids_of else ids):
            i = int(str(i).lstrip("I"))
            if i > 0:
                sc[i] += w
    return [i for i, _ in sorted(sc.items(), key=lambda x: -x[1])][:100]


def neighbour_all(strings, es_url, threads=32, ids_of=None):
    """Neighbour candidates per string (None = ES failed). ids_of: optional callable(list of neighbour strings) ->
    {string: ids}; listed neighbours vote those ids instead of institution_ids_final."""
    hits = neighbour_hits_all(strings, es_url, threads)
    lookup = ids_of(sorted({n for h in hits if h for n, _, _ in h if n})) if ids_of else None
    return [None if h is None else vote(h, lookup) for h in hits]


def pieces(s):
    """#1363 modal_dense.py: 1-2 consecutive ; , ( ) segments, at most 16."""
    parts = [p.strip() for p in re.split(r"[;,()\n|]|\s-\s", s) if len(p.strip()) >= 3]
    wins = parts + [parts[i] + ", " + parts[i + 1] for i in range(len(parts) - 1)]
    return list(dict.fromkeys(w for w in wins if w != s))[:16]


def dense_chunks_all(strings, names, model_name="intfloat/multilingual-e5-base", prefix="query: ", maxlen=128,
                     device=None, name_emb=None, batch_size=256):
    """#1363 modal_dense.py, chunks variant: whole string + pieces, exact inner product against every name
    variant, institution score = max over its variants and the string's pieces; top 100 ids per string.
    Returns (ranks, name_emb) so the caller can cache the name embeddings."""
    import numpy as np
    import torch
    from sentence_transformers import SentenceTransformer
    device = device or ("cuda" if torch.cuda.is_available() else "cpu")
    m = SentenceTransformer(model_name, device=device)
    m.max_seq_length = maxlen
    if device == "cuda":
        m.half()
    enc = lambda xs: m.encode([prefix + x for x in xs], batch_size=batch_size, normalize_embeddings=True,
                              convert_to_tensor=True, show_progress_bar=False)
    nid = np.array([i for i, _ in names])
    N = name_emb if name_emb is not None else enc([t for _, t in names])
    N = N.to(device)
    texts, owner = [], []
    for qi, s in enumerate(strings):
        for p in [s[:2000]] + pieces(s):
            texts.append(p)
            owner.append(qi)
    E = enc(texts)
    if device != "cuda":
        E, N = E.float(), N.float()
    best = [dict() for _ in strings]
    K = 200
    for st in range(0, E.shape[0], 4096):
        v, ix = (E[st:st + 4096] @ N.T).topk(K, dim=1)
        v, ix = v.float().cpu().numpy(), ix.cpu().numpy()
        for r in range(v.shape[0]):
            b = best[owner[st + r]]
            for sc, k in zip(v[r], ix[r]):
                iid = int(nid[k])
                if sc > b.get(iid, -9):
                    b[iid] = float(sc)
    return [sorted(b, key=lambda i: -b[i])[:100] for b in best], N.cpu()


def name_embeddings_cached(names, cache_path, model_name="intfloat/multilingual-e5-base", prefix="query: ", maxlen=128,
                           device=None, batch_size=256):
    """Embeddings of `names` (as dense_chunks_all encodes them), reusing a rolling per-text cache so live cards embed
    only the names that changed since the last run (oxjob #1393). The cache is rewritten holding exactly today's
    names. Returns (tensor in `names` order, number of names embedded this run)."""
    import os
    import torch
    cache = torch.load(cache_path) if os.path.exists(cache_path) else {"texts": [], "emb": None}
    row = {t: k for k, t in enumerate(cache["texts"])}
    texts = list(dict.fromkeys(t for _, t in names))
    missing = [t for t in texts if t not in row]
    new = None
    if missing:
        from sentence_transformers import SentenceTransformer
        device = device or ("cuda" if torch.cuda.is_available() else "cpu")
        m = SentenceTransformer(model_name, device=device)
        m.max_seq_length = maxlen
        if device == "cuda":
            m.half()
        new = m.encode([prefix + t for t in missing], batch_size=batch_size, normalize_embeddings=True,
                       convert_to_tensor=True, show_progress_bar=False).cpu()
    parts, at = [], {}
    for t in texts:
        if t in row:
            parts.append(cache["emb"][row[t]])
        else:
            parts.append(new[len(at)])
            at[t] = len(at)
    E = torch.stack(parts)
    tmp = cache_path + ".tmp"
    torch.save({"texts": texts, "emb": E}, tmp)
    os.replace(tmp, cache_path)
    k = {t: j for j, t in enumerate(texts)}
    return E[[k[t] for _, t in names]], len(missing)


def top5_from_model_response(mr):
    """#1363 rstudy_prep.py: the 2023 model's stored top 5 (ids > 0)."""
    if not mr:
        return []
    if isinstance(mr, str):
        mr = json.loads(mr)
    return [int(x["id"]) for x in mr if int(x["id"]) > 0]


# ---------------------------------------------------------------------------
# Decider: Jev per (string, candidate), #1363 decider_pilot.py
# ---------------------------------------------------------------------------

NAMES_IT = ("Does this affiliation string say the author is affiliated with the institution shown? Answer yes if the string names the institution "
    "(by any of its names, other names, acronyms, former names or obvious typos) or a unit that is part of it (campus, school, college, department, "
    "institute, lab, center, hospital). Answer no if the string names only a different organization (including one with a similar name or the same "
    "acronym elsewhere), only a place, only a person, or no organization at all. Several organizations may be listed; answer yes if any of them is this "
    "institution or a unit of it. A unit name counts only when the string does not present it as belonging to a different organization, and an acronym "
    "counts only when the string does not spell it out as, or attach it to, a different organization. An organization merely located on the institution's "
    "campus, or a fellowship, prize or degree named after it, is not an affiliation.")
QUESTIONS = {"names_this_institution": {"type": "noul", "instructions": NAMES_IT}}


def jev_card(ix, i):
    d = ix.inst[i]
    return {"name": d["name"], "other_names": d["alts"][:6], "acronyms": d["acr"][:4],
            "type": d["type"], "city": d["city"], "country": d["country"]}


def uncertainty(probs):
    """#1363 hybrid.py: the string is unsure at margin b when any candidate's p is in (b, 1 - b); this is the largest
    b at which it is unsure (0 = sure of everything)."""
    return max((min(p, 1.0 - p) for p in probs.values()), default=0.0)


def jev_strings(client, ix, batch, threads=64):
    """batch: [(key, string, [candidate ids])]. {key: {inst: p}} for strings whose every candidate came back."""
    items = [(k, s, i) for k, s, ids in batch for i in ids]

    def one(x):
        k, s, i = x
        r = client.decide({"affiliation_string": s, "institution": jev_card(ix, i)}, QUESTIONS)
        if r.get("ok"):
            try:
                return (k, i, float(r["answers"]["names_this_institution"]["noul"]))
            except (KeyError, TypeError, ValueError):
                return None
        return None

    got = defaultdict(dict)
    with ThreadPoolExecutor(threads) as ex:
        for res in ex.map(one, items):
            if res:
                got[res[0]][res[1]] = res[2]
    return {k: got[k] for k, _, ids in batch if len(got.get(k, {})) == len(ids)}


def jev_strings_v2(client, cards, ix, batch, threads=64):
    """decider_mode student_v2 (oxjob #2948): as jev_strings, but question v2 on cardlib's state (the card plus its ROR
    parents, units with their own records and related organizations), on the string's first 1,500 characters, as the
    A/B and the certified teacher asked it. cards = cardlib.Cards."""
    from .questions_v2 import QUESTIONS_V2
    items = [(k, s, i) for k, s, ids in batch for i in ids]

    def one(x):
        k, s, i = x
        st = cards.state_v2(s[:1500], i, ix)
        if st is None:
            return None
        r = client.decide(st, QUESTIONS_V2)
        if r.get("ok"):
            try:
                return (k, i, float(r["answers"]["names_this_institution"]["noul"]))
            except (KeyError, TypeError, ValueError):
                return None
        return None

    got = defaultdict(dict)
    with ThreadPoolExecutor(threads) as ex:
        for res in ex.map(one, items):
            if res:
                got[res[0]][res[1]] = res[2]
    return {k: got[k] for k, _, ids in batch if len(got.get(k, {})) == len(ids)}


def empty_name_hit(F, s, cands, ids):
    """decider_mode student_v2 routing (oxjob #2948 PREREG_ab2 Amendment 1, B2): the first pass kept nothing although
    some candidate's display name or alternative name (never an acronym) is in the string on token boundaries
    (Features.best_name's span: folded, non-word runs to one space, padded, the padded name >= 6 characters). Such a
    string goes to the Jev tier however sure the first pass was: the student misses some plainly named institutions."""
    if ids or not cands:
        return False
    low = F.norm(s)
    for i in cands:
        if i in F.ix.inst:
            h = F.best_name(i, low, s)
            if h and h[1] >= 0:
                return True
    return False


def candidates(ix, ranks):
    """The pool (#1363 decider.pool) restricted to institutions with a card."""
    return [i for i in pool(ranks) if i in ix.inst]


# Same-name universities in different countries that the chooser keeps together on a string naming only the shared
# name (oxjob #1803). Smaller namesake id -> (bigger namesake id, the smaller one's own location words). When both are
# chosen, the smaller stays only if the string carries one of its location words; otherwise the bigger one alone is kept
# (the job's rule for these pairs: a namesake only on its own location evidence). A listed word anywhere in the string
# keeps both, which is the answer before this rule, so a word list errs toward more words, never fewer. Each pair was
# checked against hand-read strings first; add a pair the same way, never by rule. Words are matched on the string and
# on its folded copy (accents dropped, punctuation to spaces: "Tōkyō" -> "tokyo", "Phnom-Penh" -> "phnom penh").
NAMESAKE_PAIRS = {
    # Korea University (Kodaira, Tokyo) vs Korea University (Seoul). 朝鮮大学校 is the Tokyo school's own name; not the
    # Korean 조선대학교, which is also Chosun University (Gwangju).
    4210161052: (197347611, re.compile(
        r"kodaira|ogawa|tokyo|tokio|japan|nippon|nihon|\bjpn\b|\bac jp\b|朝鮮大学校|日本|東京|小平|도쿄|일본", re.I)),
    # Western University (Phnom Penh) vs Western University (London, Ontario)
    4210116551: (125749732, re.compile(
        r"cambodia|cambodge|kampuchea|phnom\s*penh|\bedu kh\b|\bcom kh\b|កម្ពុជា|ភ្នំពេញ", re.I)),
    # Western University (Kanchanaburi; campuses near Bangkok) vs Western University (London, Ontario)
    4405277831: (125749732, re.compile(
        r"thailand|\bthai\b|kanchanaburi|watchara\s*pho?l|watcharaphon|hua[iy]\s*krachao|pathum\s*thani|lam\s*luk\s*ka|"
        r"bangkok|buri\s*ram|\bac th\b|ไทย|กาญจนบุรี|ปทุมธานี|วัชรพล|เวสเทิร์น", re.I)),
}
NAMESAKE_TAG = "namesake1"  # appended to matcher_version (every row) and to decider (rows where a namesake was dropped)


def _folded(s):
    from .retrieve import fold
    return re.sub(r"[\W_]+", " ", fold(s).lower())


def one_namesake(s, ids):
    """oxjob #1803: drop the smaller of a listed same-name pair (NAMESAKE_PAIRS) when the chooser kept both and the
    string carries none of the smaller one's location words. Other ids pass through unchanged, in their order."""
    ids = list(ids)
    chosen = {int(i) for i in ids}
    pairs = [(small, words) for small, (big, words) in NAMESAKE_PAIRS.items() if small in chosen and big in chosen]
    if not pairs:
        return ids
    s = s or ""
    f = _folded(s)
    drop = {small for small, words in pairs if not (words.search(s) or words.search(f))}
    return [i for i in ids if int(i) not in drop]


def decide_many(dec, items):
    """Decider.decide over many strings with one predict_proba call (identical output, one tree walk per chunk).
    items: [(s, js, ranks)] -> [(ids, probs)]."""
    import numpy as np
    rows, spans = [], []
    for s, js, ranks in items:
        R = dec.F.rows(s, js, ranks, dec.m["no_p"], getattr(dec, "fset", "v1"))
        spans.append((len(rows), len(rows) + len(R), R))
        rows.extend(f for _, f in R)
    P = dec.m["clf"].predict_proba(np.asarray(rows, dtype=float))[:, 1] if rows else []
    out = []
    for a, b, R in spans:
        probs = {i: float(p) for (i, _), p in zip(R, P[a:b])}
        out.append((sorted(i for i, p in probs.items() if p >= dec.m["t"]), probs))
    return out
