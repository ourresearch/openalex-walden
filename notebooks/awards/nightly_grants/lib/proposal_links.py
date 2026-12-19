"""Daily proposal links (oxjob #2933): a new Open Grants record is linked to the award that funded it, with no person in the loop.

What Kyle asked (his words; the rules are his 4 Dec 2026 plan, PLAN.md section 2, text 60ed1273):
- daily: "when there's a new open grant proposal, link it to our output" (7 Dec meeting, 00:21:29; its summary: "integrate into
  daily ingestion"). Open Grants only: DataCite "Proposal" deposits stay with the weekly review (proposals/REVIEW.md).
- proposal text only: never reviews, summary statements, personal statements or reports. Skip GRFP and other personal fellowships.
- each link keyed by the funder and its award number, with who asserted it: matcher | reviewer | curator. This job is `matcher`.

ProposalLinks.py (jobs/award_proposal_links.yaml, daily at 22:30 UTC, before the 00:00 UTC Nightly) calls `run`:
1. Reads the OGrants repository and keeps the records not decided yet (proposal_review.ledger 'new': in neither
   proposals/decided.csv nor award_proposals.csv) whose latest answer from this job is not for the same text (content hash).
2. Rules in code, before any model call, each written as verdict `rule` with its reason: not funded; a personal fellowship;
   no proposal link (Kyle's label rule); not a public URL; the document already served (either file or this table).
   A link whose host name does not resolve, or that does not answer (HEAD, then a 1-byte GET; 20 s each), writes nothing:
   the record is tried again the next day (totals dns_failed, dead_link).
3. Candidate awards (awards with a funder and an award number): 2dfe8eda's search and ranking, top 10. Opus 5.5 is asked the
   18 Dec blind check's prompt, with rule 2 tightened on 18 Dec after the check (post hoc): the same investigators on another
   topic is another award (springer_nathan_2018, the check's one wrong link). ai_query; a reply that names no candidate and is
   not NONE (empty, no JSON, another award) is asked again, up to 3 passes, then left unanswered (no row; the run fails, the
   alarm); before each pass the spend estimate must stay under max_usd.
4. A pick whose award already serves a proposal, or whose award or document two records picked in one run, is `held` (left for
   the weekly review); any other pick is `link`; NONE is `none`.
Every answer is appended to openalex.awards.award_proposal_links. The Nightly serves each record's latest answer when it is
`link` (award_proposals.relation, asserted_by matcher), unless a person has decided the record (decided.csv or
award_proposals.csv) or award_proposals.csv serves its document: a person wins. The weekly review sees every record this job
answered, as before (they are not in decided.csv): a confirm is a reviewer row, a reject a decided.csv row; either takes over.

The check (#2933, auto-1218): Opus 5.5 failed the pre-registered 11 Dec bar on OGrants and DataCite together. Rescored after the
fact on Open Grants only (not a pre-registered pass): of 81 links this job would have served, 80 were right (98.8% precision);
it found 79 of the 116 reviewed links (68% recall). With rule 2 made strict and the same 151 prompts asked again (post hoc, not
blind): 150 answers unchanged, springer_nathan_2018 NONE, so 80 links, 80 right. The weekly review still sees every record this
job answers.
"""
import difflib
import hashlib
import ipaddress
import json
import random
import re
import socket
import ssl
import time
import urllib.error
import urllib.request
from urllib.parse import parse_qsl, unquote, urlsplit

import award_proposals
import proposal_review

TABLE = "openalex.awards.award_proposal_links"
AWARDS = "openalex.awards.awards_api"
MODEL = "databricks-claude-opus-5-5"
PRICE = (4.0, 20.0)                   # USD per million input / output tokens
OUT_TOKENS = 1500                     # the check's room to think: at 300, replies came back empty (18 Dec)
PASSES = 3                            # one ask, then up to two re-asks of empty replies
TOP = 10                              # candidate awards shown per record, as in the check
LINK_TIMEOUT = 20                     # seconds per request of the link check
ISSUER_MISSING = 20                   # OpenSSL X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY: the server left out an intermediate
FETCH_TIMEOUT = 120
TITLE_MATCH = {"ogrants": 0.85}       # similarity at which an award "carries the record's title"
YEARS = 2                             # a start year further than this from the record's is flagged (outside NIH)
CANDIDATE_CAP = 2000                  # candidate awards read per record (number and title matches first)
VERDICTS = ("link", "none", "held", "rule")
COLUMNS = ("asked_at", "source", "source_id", "content_hash", "ogrants_commit", "verdict", "reason", "url", "award_id",
           "funder_id", "funder_award_id", "model", "reply")
SCHEMA = ("asked_at TIMESTAMP, source STRING, source_id STRING, content_hash STRING, ogrants_commit STRING, verdict STRING, "
          "reason STRING, url STRING, award_id BIGINT, funder_id BIGINT, funder_award_id STRING, model STRING, reply STRING")


def ddl(table=TABLE):
    """The answers table; the release creates it in prod before the push (the Nightly binds it), the job keeps it."""
    return (f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) COMMENT 'oxjob #2933: the daily proposal matcher''s answers, one row "
            "per record and answer (lib/proposal_links.py); the Nightly serves each record''s latest link'")

# ---------- the record: 2dfe8eda's rules (lib/proposal_review.py at 2dfe8eda), unchanged ----------

STOP = {"the", "of", "and", "for", "in", "on", "a", "an", "to", "foundation", "national", "research", "council", "institute",
        "institutes", "science", "sciences", "fund", "agency", "trust", "program", "programme", "office", "us", "u", "s",
        "department", "ministry", "american", "society", "association", "university", "health", "cancer", "medical", "royal",
        "german", "canadian", "australian", "japan", "japanese"}
PROPOSAL_LABEL = re.compile(r"proposal|application|project description|research plan|research strategy|narrative|all documents|"
                            r"full text|grant", re.I)
NOT_PROPOSAL_LABEL = re.compile(r"review|summary statement|personal statement|report|rating|score|letter|budget|cv|biosketch|"
                                r"response", re.I)
NOT_PROPOSAL_URL = re.compile(r"summary[-_ ]*statement|personal[-_ ]*statement|[-_/]reviews?[-_.]"      # rebeiro_peter_2017
                              r"|nsf\.gov/awardsearch|reporter\.nih\.gov|cordis\.europa\.eu/project|gepris\.dfg\.de|gtr\.ukri\.org"
                              r"|data\.snf\.ch/grants|p3\.snf\.ch", re.I)   # the funder's award page is not the proposal (hayes_katherine_2022)
NIH_ID = re.compile(r"(?<![A-Za-z0-9])[0-9]?([A-Z][0-9]{2})[-_ ]?([A-Z]{2}[0-9]{6})", re.I)   # R44AI115877, 5R01GM123456
NIH_ACTIVITY = re.compile(r"(?<![A-Za-z0-9])([DFGKPRSTU][0-9]{2})(?![0-9])")   # a mechanism named alone: R44-Liu-Application.pdf
NUMBER = re.compile(r"(?<![0-9])[0-9]{5,9}(?![0-9])")                         # 1750280, 323416 (of 323416-Z-24-Z)
FELLOWSHIP = re.compile(r"fellowship|fellow\b|scholarship|\bgrfp\b|\bcsgf\b|\bprfb\b|\bnrsa\b|\bf3[0-3]\b|"
                        r"doctoral (?:award|grant)|graduate (?:research )?(?:award|grant)", re.I)


def front_matter(text):
    """One record's front matter text (proposal_review.read_ogrants) as a dict, or None. safe_load only: nothing is executed."""
    import yaml
    try:
        meta = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    if not isinstance(meta, dict):
        return None
    return {str(k): (v if isinstance(v, (str, int, float, list, bool, type(None))) else str(v)) for k, v in meta.items()}


def as_list(v):
    if v is None:
        return []
    if isinstance(v, list):
        return [str(x).strip() for x in v if str(x).strip()]
    s = str(v).strip()
    if s.count("http") > 1:           # several URLs in one string (OGrants' one-author template squeezes teams into one field)
        return [p.strip() for p in re.split(r",\s*(?=https?://)", s) if p.strip()]
    return [s] if s else []


def proposal_link(r):
    """Kyle's rule (#2933 PLAN): the first link labelled Proposal / Application (then one labelled All Documents and the like),
    else the first unlabelled one; never reviews, summary statements, personal statements or reports. A lone link is the proposal."""
    urls, names = as_list(r.get("link")), as_list(r.get("link_name"))
    ls = [(u, names[i] if i < len(names) else ("Proposal" if len(urls) == 1 else "")) for i, u in enumerate(urls)
          if not NOT_PROPOSAL_URL.search(unquote(str(u)))]                # the file name says what a label may not
    for strict in (True, False):
        for u, lab in ls:
            if lab and PROPOSAL_LABEL.search(lab) and not NOT_PROPOSAL_LABEL.search(lab) \
                    and (not strict or re.search(r"proposal|application", lab, re.I)):
                return u
    return next((u for u, lab in ls if not lab), None)


def clean_url(u):
    """The served form of a link: trimmed, without its #fragment (Zenodo's #.Y8ald...); None unless it is a clean http(s) URL."""
    u = (u or "").strip().split("#", 1)[0]
    return u if award_proposals.URL.fullmatch(u) else None


def funded(r):
    s = str(r.get("status") or "").strip().lower()
    return s in ("funded", "partially funded")


def fellowship(r):
    """A personal fellowship (Kyle's plan: never linked). Read from the programme, the title and the funder text."""
    return bool(FELLOWSHIP.search(" ".join(str(r.get(k) or "") for k in ("program", "title", "funder"))))


def words(s):
    return re.sub(r"[^a-z0-9 ]", " ", str(s or "").lower()).split()


def similarity(a, b):
    """0..1 on lower-case words; a title with no Latin letters or digits matches nothing (two empty titles are not a match)."""
    x, y = " ".join(words(a)), " ".join(words(b))
    return round(difflib.SequenceMatcher(None, x, y).ratio(), 3) if x and y else 0.0


def search_words(title, n=3):
    """The record title's n longest distinct words (4+ letters): an award is a title candidate when its title holds all of them."""
    return sorted({w for w in words(title) if len(w) > 3}, key=lambda w: (-len(w), w))[:n]


def surnames(r, stem):
    """Surnames of everyone in the author string (first listed first), then the file name's surname (lastname_firstname_year)."""
    out = []
    a = r.get("author")
    a = " and ".join(str(x) for x in a if x) if isinstance(a, list) else str(a or "")
    for person in re.split(r"\s+and\s+|,|;|&", a):
        toks = [t for t in person.strip().split() if t and not re.fullmatch(r"[A-Z]\.?|etal|et|al\.?", t)
                and not re.fullmatch(r"\(?(?:ph\.?d|m\.?d|pi|co-pi|jr|sr|dr|prof)\.?\)?,?", t, re.I)]
        if toks:
            out.append(toks[-1].strip(".").lower())
    f = stem.split("_")[0].lower()
    if f.isalpha() and f not in out and f not in ("team", "anonymous", "ioi"):
        out.append(f)
    return [s for s in out if s]


def year(r):
    y = str(r.get("year") or "").strip()
    return int(y) if y.isdigit() else None


# OGrants funder text -> what the award's funder name must say. NIH awards carry the institute (NIAID, NCI...), not "NIH".
FUNDER_FAMILIES = [
    (r"swiss", r"Swiss National Science|Schweizerischer Nationalfonds|\bSNSF\b"),
    (r"national science foundation|^nsf\b", r"^National Science Foundation|^U\.?S\.? National Science Foundation|^Directorate for|"
                                            r"^Division of"),
    (r"national institutes? of health|^nih\b|nih /|allergy and infectious|national cancer institute|"
     r"national institute (?:of|on) (?!standards|justice|food)",
     r"National Institutes? (?:of|on) (?!Standards|Justice|Food)|National Center for|National Cancer|National Eye|National Heart|"
     r"National Human Genome|National Library of Medicine|Fogarty|^Office of the Director|^NIH"),
    (r"department of energy|^doe$", r"Department of Energy|Office of Science|Energy Efficiency|ARPA-E"),
    (r"sloan", r"Sloan"),
    (r"^nwo$|nederlandse organisatie|dutch research council", r"Nederlandse Organisatie|\bNWO\b|Netherlands Organisation|Dutch Research "
                                                              r"Council|ZonMw"),
    (r"europe|^eu$|^erc$", r"European|\bERC\b"),
    (r"\bnasa\b|aeronautics", r"Aeronautics|\bNASA\b"),
    (r"wellcome", r"Wellcome"),
    (r"chan zuckerberg", r"Chan Zuckerberg"),
    (r"moore", r"Moore"),
    (r"^dfg$|deutsche forschungsgemeinschaft", r"Deutsche Forschungsgemeinschaft|\bDFG\b"),
    (r"^bbsrc$|^nerc$|ukri|uk research and innovation", r"Biotechnology and Biological|Natural Environment Research|UK Research and "
                                                         r"Innovation|\bUKRI\b"),
    (r"australian research council|^arc$", r"Australian Research Council"),
]


def funder_ok(raw, award_funder):
    """Does the award's funder agree with the record's funder text? A known family by its pattern, else a shared distinctive word."""
    raw, award_funder = str(raw or "").strip(), str(award_funder or "")
    if not raw or raw.lower() in ("none", "multiple"):
        return False
    for mine, theirs in FUNDER_FAMILIES:
        if re.search(mine, raw, re.I):
            return bool(re.search(theirs, award_funder, re.I))
    a, b = set(words(raw)) - STOP, set(words(award_funder)) - STOP
    return bool(a & b) or similarity(raw, award_funder) > 0.8


def nih(award_funder):
    """Is the award's funder an NIH institute? NIH keeps an award's number across renewals, so a year gap there is no signal."""
    return bool(re.search(FUNDER_FAMILIES[2][1], str(award_funder or ""), re.I))


def link_hints(urls):
    """Award numbers and NIH mechanisms a record's links name in a file name or query (AWD_ID=1750280), from every link, the
    award pages and reviews included (Neon, 11 Dec: read every URL). A hint ranks candidates; it is never proof. A last path
    segment that is only digits (zenodo.org/record/7795521) is a repository's id, not an award number."""
    ids, numbers, activities = set(), set(), set()
    for u in urls:
        parts = urlsplit(unquote(str(u)))
        segs = [x for x in parts.path.split("/") if x]
        text = " ".join(([segs[-1]] if segs and not segs[-1].isdigit() else []) + [v for _, v in parse_qsl(parts.query)])
        for m in NIH_ID.finditer(text):
            ids.add((m.group(1) + m.group(2)).upper())
            activities.add(m.group(1).upper())
        numbers |= set(NUMBER.findall(text))
        activities |= {a.upper() for a in NIH_ACTIVITY.findall(text)}
    return {"nih": sorted(ids), "numbers": sorted(numbers), "activities": sorted(activities)}


def reviewed_key(cand):
    return (str(cand.get("funder_id")), (cand.get("funder_award_id") or "").strip().lower())


def score(rec, stem, award, hints, keys, source="ogrants", funder_text=None):
    """One candidate award with its flags. `award`: id, display_name, funder_id, funder_name, funder_award_id, start_year,
    investigators (lower-case family names, lead first), route (how it was found, DataCite only)."""
    fa = str(award.get("funder_award_id") or "").strip()
    fams = [f for f in (award.get("investigators") or []) if f]
    names = surnames(rec, stem) if source == "ogrants" else []
    y = year(rec) if source == "ogrants" else None
    raw = funder_text if funder_text is not None else [rec.get("funder")]
    m, num = NIH_ID.search(fa), NUMBER.search(fa)
    s = {"award_id": award["id"], "funder_id": award.get("funder_id"), "funder_award_id": fa, "title": award.get("display_name"),
         "funder": award.get("funder_name"), "start_year": award.get("start_year"),
         "title_sim": similarity(rec.get("title"), award.get("display_name")),
         "funder_ok": award.get("route") == "named_number" or any(funder_ok(r, award.get("funder_name")) for r in raw),
         "pi_ok": bool(names) and any(n in re.split(r"[\s-]+", f) for f in fams for n in names),
         "pi_known": bool(fams) and bool(names),
         "year_diff": (award["start_year"] - y) if (y and award.get("start_year")) else None}
    s["number_in_link"] = bool((m and (m.group(1) + m.group(2)).upper() in hints["nih"]) or (num and num.group(0) in hints["numbers"]))
    mech = m.group(1).upper() if m else None
    s["mechanism"] = None if not (mech and hints["activities"]) else ("match" if mech in hints["activities"] else "conflict")
    flags = []
    if s["title_sim"] >= TITLE_MATCH[source]:
        flags.append("title")
    flags.append("funder" if s["funder_ok"] else "other_funder")
    if s["pi_ok"]:
        flags.append("investigator")
    elif s["pi_known"]:
        flags.append("other_investigator")             # collaborative NSF siblings: each institution's award names its own PI
    if s["year_diff"] is not None and abs(s["year_diff"]) > YEARS and not nih(s["funder"]):
        flags.append("year_gap")                       # jensen_jan_2006c: NSF renews under a new number
    if s["number_in_link"]:
        flags.append("number_in_link")
    if s["mechanism"]:
        flags.append("mechanism_" + s["mechanism"])    # liu_yingru_2016: the file names R44, the R43 shares the serial
    if award.get("route"):
        flags.append(award["route"])                   # DataCite: named_number (the deposit names it) or work_link (OpenAlex links it)
    if reviewed_key(s) in keys:
        flags.append("served")                         # the award already serves a proposal: a second document is a person's call
    s["flags"] = flags
    return s


def rank(cands, source):
    bar = TITLE_MATCH[source]
    return sorted(cands, key=lambda s: (not (s["number_in_link"] and s["funder_ok"]), s["mechanism"] == "conflict",
                                        not (s["title_sim"] >= bar and s["funder_ok"] and (s["pi_ok"] or not s["pi_known"])),
                                        "named_number" not in s["flags"], -s["title_sim"], not s["pi_ok"], not s["funder_ok"],
                                        str(s["award_id"])))


def ogrants_candidates(spark, awards_table, records):
    """{stem: [candidate award]} for OGrants records: awards whose number a link names (or whose NIH id it names), awards whose
    title holds the record title's 3 longest words, and awards one of whose investigators carries a record surname with a start
    year within 2 of the record's (any year if it has none). Only awards with a funder and an award number: a link is keyed by
    both, and the Nightly serves no key without them."""
    probe = []
    for s, r in records.items():
        h = link_hints(as_list(r.get("link")))
        probe.append((s, search_words(r.get("title")), surnames(r, s), year(r), h["numbers"], h["nih"]))
    out = {s: [] for s, *_ in probe}
    if not probe:
        return out
    spark.createDataFrame(probe, "stem STRING, words ARRAY<STRING>, names ARRAY<STRING>, year INT, nums ARRAY<STRING>, "
                                 "nih ARRAY<STRING>").createOrReplaceTempView("review_probe")
    rows = spark.sql(f"""
      WITH a AS (
        SELECT id,display_name,funder_id,funder.display_name funder_name,funder_award_id,start_year,
          split(trim(regexp_replace(lower(coalesce(display_name,'')),'[^a-z0-9 ]',' ')),' +') toks,
          filter(concat(array(lower(lead_investigator.family_name)),transform(coalesce(investigators,array()),x -> lower(x.family_name))),
                 x -> x IS NOT NULL) fams,
          regexp_extract(coalesce(funder_award_id,''),'(?<![0-9])([0-9]{{5,9}})(?![0-9])',1) num,
          upper(regexp_extract(coalesce(funder_award_id,''),'([A-Za-z][0-9]{{2}}[A-Za-z]{{2}}[0-9]{{6}})',1)) nih
        FROM {awards_table} WHERE funder_id IS NOT NULL AND trim(coalesce(funder_award_id,''))<>'')
      SELECT * FROM (
        SELECT p.stem,a.id,a.display_name,a.funder_id,a.funder_name,a.funder_award_id,a.start_year,a.fams,
          row_number() OVER (PARTITION BY p.stem ORDER BY
            CASE WHEN (a.num<>'' AND array_contains(p.nums,a.num)) OR (a.nih<>'' AND array_contains(p.nih,a.nih)) THEN 0
                 WHEN size(p.words)>=2 AND size(array_except(p.words,a.toks))=0 THEN 1 ELSE 2 END, a.id DESC) n
        FROM review_probe p JOIN a
          ON (a.num<>'' AND array_contains(p.nums,a.num)) OR (a.nih<>'' AND array_contains(p.nih,a.nih))
          OR (size(p.words)>=2 AND size(array_except(p.words,a.toks))=0)
          OR (arrays_overlap(p.names,flatten(transform(a.fams, x -> split(x,'[ -]+'))))
              AND (p.year IS NULL OR abs(a.start_year-p.year)<=2)))
      WHERE n<={CANDIDATE_CAP}""").collect()
    for x in rows:
        out[x.stem].append({"id": "G" + str(x.id), "display_name": x.display_name, "funder_id": x.funder_id,
                            "funder_name": x.funder_name, "funder_award_id": (x.funder_award_id or "").strip(), "start_year": x.start_year,
                            "investigators": list(x.fams or [])})
    return out


# ---------- the prompt: the 18 Dec blind check's (auto-1218/blind_check.py), with rule 2 tightened on 18 Dec after the check, post hoc (strict-1218) ----------

INSTRUCTIONS = """You link a funded research proposal's public text to the award that funded it, for OpenAlex's awards database.
Below is one record and the candidate awards a search found for it (their order means nothing).

Answer with the one candidate award that funded the proposal this record is, or NONE. Rules:
1. Proposal text only: the application or proposal as submitted to the funder. Answer NONE when the record's documents are
   reviews, panel or NIH summary statements, personal statements, progress or final reports, deliverables, data management
   plans, data, software, slides, posters, protocols, or another project output filed as a "Proposal".
2. Answer an award only when exactly one candidate clearly is this proposal's award: the funder agrees, the years fit, and
   it is the same project (the titles, or the award's title and the record's subject, describe the same work). The same
   investigators on a different topic is a different award. Otherwise NONE.
3. Several candidates that could all be it (phases of one project such as NIH R43 and R44, a renewal or continuation under a new
   number, sibling awards of one collaborative project, the same title twice): pick one only if the record itself settles it
   (an award number, a mechanism, or the record's author is an investigator on exactly one of them); else NONE.
4. A renewal is not the original award and an original is not its renewal. Outside NIH (which keeps one number across
   renewals), an award starting more than 2 years before or after the record's year is a different award.
5. Personal fellowships (NSF GRFP, postdoctoral and graduate fellowships, scholarships): NONE.
Reply with exactly one line of JSON and nothing else: {"award": "G<digits>" or "NONE", "reason": "<one short sentence>"}"""

AWARD_FACTS = """SELECT a.id, a.display_name, substr(a.description,1,700) description, a.funder.display_name funder,
    a.funder_id, a.funder_award_id, a.funder_scheme, a.funding_type, a.amount, a.currency, a.start_year, a.end_year,
    concat_ws(' ', a.lead_investigator.given_name, a.lead_investigator.family_name) lead,
    slice(transform(coalesce(a.investigators, array()), i -> concat_ws(' ', i.given_name, i.family_name)), 1, 8) investigators,
    a.lead_investigator.affiliation.name lead_affiliation
  FROM {awards} a JOIN proposal_link_ids b ON a.id = b.id"""


def shuffled(k, cands):
    c = list(cands)
    random.Random(int(hashlib.sha256(k.encode()).hexdigest()[:12], 16)).shuffle(c)
    return c


def award_lines(cands, awards):
    out = []
    for g in cands:
        a = awards.get(g) or {}
        inv = [x for x in (a.get("investigators") or []) if x and x.strip()]
        lead = (a.get("lead") or "").strip()
        title = (a.get("display_name") or "(no title)")[:300]   # the check's prompt kept the title's own spacing
        bits = [f"{g}: \"{title}\"", f"funder: {a.get('funder')}", f"award number: {a.get('funder_award_id')}"]
        if a.get("funder_scheme"):
            bits.append(f"scheme: {a['funder_scheme']}")
        bits.append(f"years: {a.get('start_year') or '?'}-{a.get('end_year') or '?'}")
        if lead:
            bits.append(f"lead investigator: {lead}" + (f" ({a['lead_affiliation']})" if a.get("lead_affiliation") else ""))
        others = [x for x in inv if x.strip() != lead]
        if others:
            bits.append("investigators: " + ", ".join(others))
        if a.get("amount"):
            bits.append(f"amount: {a['amount']:,.0f} {a.get('currency') or ''}".strip())
        line = "- " + "; ".join(bits)
        if a.get("description"):
            line += "\n  description: " + re.sub(r"\s+", " ", a["description"])[:500]
        out.append(line)
    return "\n".join(out)


def og_record(stem, r):
    keep = ("title", "author", "year", "funder", "program", "status", "institution", "discipline")
    lines = [f"OGrants record {stem} (a collection of openly shared grant proposals)"]
    lines += [f"{k}: {r[k]}" for k in keep if r.get(k) not in (None, "")]
    urls = r.get("link") if isinstance(r.get("link"), list) else [r.get("link")]
    names = r.get("link_name") if isinstance(r.get("link_name"), list) else ([r.get("link_name")] if r.get("link_name") else [])
    for i, u in enumerate(u for u in urls if u):
        lab = names[i] if i < len(names) else ""
        lines.append(f"link: {u}" + (f"  (labelled: {lab})" if lab else ""))
    return "\n".join(lines)


def prompt(stem, r, cands, awards):
    k = "ogrants:" + stem
    return INSTRUCTIONS + "\n\nRECORD\n" + og_record(stem, r) + "\n\nCANDIDATE AWARDS\n" + award_lines(shuffled(k, cands), awards)


def pick(reply, cands):
    """(award id or 'NONE', reason) when the reply's JSON award is one of the candidates or NONE; (None, '') when the reply is
    not an answer (empty, no JSON, no "award", or an award that is not a candidate): asked again, never written as a none."""
    m = re.search(r"\{.*\}", reply or "", re.S)
    try:
        got = json.loads(m.group(0)) if m else None
    except ValueError:
        got = None
    a = got.get("award") if isinstance(got, dict) else None
    a = a.strip() if isinstance(a, str) else None
    if a is None or (a.upper() != "NONE" and a not in cands):
        return None, ""
    return ("NONE" if a.upper() == "NONE" else a), str(got.get("reason", "") or "")[:500]


def usd(chars_in, chars_out):
    """Estimated spend: 3.5 characters a token."""
    return chars_in / 3.5 * PRICE[0] / 1e6 + chars_out / 3.5 * PRICE[1] / 1e6


def ask_sql(endpoint=MODEL, parallel=8):
    """One ai_query pass over proposal_link_prompts; the repartition sits BELOW ai_query (claims.ask_sql's note)."""
    return f"""SELECT k, r.result reply, r.errorMessage err FROM (
  SELECT p.k, ai_query('{endpoint}', p.prompt, modelParameters => named_struct('max_tokens', {OUT_TOKENS}), failOnError => false) r
  FROM (SELECT /*+ REPARTITION({int(parallel)}) */ k, prompt FROM proposal_link_prompts) p)"""


def ask(spark, prompts, max_usd, endpoint=MODEL, usable=lambda k, reply: bool(reply)):
    """{key: reply} for [(key, prompt)]: up to PASSES passes over the keys still without a usable reply (`usable(key, reply)`;
    run's: pick finds an answer in it). Before each pass the estimate (its prompts, and every reply at the token limit) plus what
    was spent must stay under max_usd; else the pass is not started. Returns (replies, estimated spend, why it stopped or None)."""
    got, spent, why = {}, 0.0, None
    for n in range(PASSES):
        todo = [(k, p) for k, p in prompts if not got.get(k)]
        if not todo:
            break
        est = usd(sum(len(p) for _, p in todo), OUT_TOKENS * 3.5 * len(todo))
        if spent + est > max_usd:
            why = f"max_usd: pass {n + 1} not started (estimate ${est:.2f}, spent ${spent:.2f}, cap ${max_usd:.2f})"
            break
        spark.createDataFrame(todo, "k STRING, prompt STRING").createOrReplaceTempView("proposal_link_prompts")
        rows = spark.sql(ask_sql(endpoint)).collect()
        billed = {r.k for r in rows if not r.err}   # an empty reply is billed (its thinking ran to the limit); an error is not
        spent += usd(sum(len(p) for k, p in todo if k in billed),
                     sum(len(r.reply) if r.reply else OUT_TOKENS * 3.5 for r in rows if not r.err))
        for r in rows:
            if r.reply and usable(r.k, r.reply):
                got[r.k] = r.reply
    return got, spent, why


# ---------- the link: public, and answering ----------

class _PublicRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not public_url(newurl):
            raise urllib.error.URLError("redirect to a non-public URL")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def public_url(u):
    """REVIEW.md's fetch rule: http(s), a host name (never an IP address, localhost, .local, .internal or .lan) whose every
    address is public. True or False; None when the name does not resolve now (a DNS failure): not known, tried again tomorrow."""
    try:
        parts = urlsplit(u)
        host = (parts.hostname or "").lower().rstrip(".")
    except ValueError:
        return False
    if parts.scheme not in ("http", "https") or not host or host == "localhost" or host.endswith((".local", ".internal", ".lan", ".localhost")):
        return False
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    try:
        addrs = {a[4][0] for a in socket.getaddrinfo(host, None)}
    except UnicodeError:
        return False                                       # not a host name
    except OSError:                                        # socket.gaierror: the lookup failed
        return None
    if not addrs:
        return None
    return all(ipaddress.ip_address(a.split("%")[0]).is_global for a in addrs)


def link_answers(u, timeout=LINK_TIMEOUT):
    """Does the document answer? HEAD, then (a server that refuses HEAD) a GET of its first byte. Only the status is read.
    A server whose certificate chain a browser completes but Python cannot (it leaves out an intermediate, as www.niaid.nih.gov
    does: OpenSSL's X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY, verify code 20) is asked once more without checking the
    chain: still only its status is read, never its content. Any other certificate failure (expired, self-signed, another
    host's) means the link does not answer."""
    for context in (None, ssl._create_unverified_context()):
        opener = urllib.request.build_opener(_PublicRedirects, urllib.request.HTTPSHandler(context=context))
        chain = False
        for method, headers in (("HEAD", {}), ("GET", {"Range": "bytes=0-0"})):
            req = urllib.request.Request(u, method=method, headers={"User-Agent": "OpenAlex walden (proposal links)", **headers})
            try:
                with opener.open(req, timeout=timeout) as resp:
                    if resp.status < 400:
                        return True
            except urllib.error.URLError as e:
                chain = chain or (isinstance(e.reason, ssl.SSLCertVerificationError)
                                  and getattr(e.reason, "verify_code", None) == ISSUER_MISSING)
            except (OSError, ValueError):
                pass
        if not chain:
            return False
    return False


def fetch_ogrants(url=proposal_review.TARBALL, timeout=FETCH_TIMEOUT):
    """The OGrants repository's .tar.gz. A failure stops the run: on serverless it means the job cannot reach the internet."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "OpenAlex walden (proposal links)"})
        return urllib.request.urlopen(req, timeout=timeout).read()
    except (urllib.error.URLError, OSError) as exc:
        raise RuntimeError(f"NO_INTERNET: could not read {url} ({exc}); nothing was asked or written") from exc


# ---------- the run ----------

NO_DNS = "host name did not resolve"


def rule(stem, r, served_urls, url_public=public_url):
    """(reason, url) for a record the rules stop before the model (reason None: it goes on). Kyle's plan, in order.
    NO_DNS is no rule: run writes no row and tries the record again tomorrow."""
    if r is None:
        return "no front matter", None
    if not funded(r):
        return "not funded", None
    if fellowship(r):
        return "personal fellowship (Kyle's plan: never linked)", None
    url = clean_url(proposal_link(r))
    if not url:
        return "no proposal link", None
    public = url_public(url)
    if public is None:
        return NO_DNS, url
    if not public:
        return "not a public URL", url
    if url.lower() in served_urls:
        return "document already served", url
    return None, url


def answered(spark, table=TABLE):
    """{stem: latest row} of this job's OGrants answers. Ties on asked_at break as award_proposals.matcher_sql breaks them."""
    out = {}
    for x in spark.sql(f"""SELECT source_id,content_hash,verdict,url,funder_id,funder_award_id,asked_at FROM {table}
                           WHERE source='ogrants' ORDER BY asked_at,content_hash,url""").collect():
        out[x.source_id] = x
    return out


def served(package_root, standing, stem):
    """Document urls (lower case) and award keys (funder_id, lower number) already serving, besides `stem`'s own standing link:
    award_proposals.csv plus this job's other standing links. (A linked record whose text changes is asked again; its own
    link must not stop it.)"""
    rows = award_proposals.read_rows(package_root)
    links = [x for s, x in standing.items() if s != stem]
    urls = {r["url"].strip().lower() for r in rows} | {x.url.strip().lower() for x in links}
    keys = {reviewed_key(r) for r in rows} | {(str(x.funder_id), (x.funder_award_id or "").strip().lower()) for x in links}
    return urls, keys


def run(spark, package_root, blob, now, max_usd, table=TABLE, awards_table=AWARDS, endpoint=MODEL, link_ok=link_answers,
        url_public=public_url):
    """One day: answers appended to `table`; returns the totals. `blob`: the OGrants .tar.gz (fetch_ogrants)."""
    texts, commit = proposal_review.read_ogrants(blob)
    dec = proposal_review.decided(package_root)
    if len(texts) < proposal_review.MIN_OGRANTS or len(dec) < proposal_review.MIN_DECIDED:
        raise RuntimeError(f"SOURCE_TOO_SMALL: {len(texts)} OGrants records, {len(dec)} decided")
    spark.sql(ddl(table))
    done = answered(spark, table)
    standing = {stem: row for stem, row in done.items() if row.verdict == "link" and ("ogrants", stem) not in dec}

    def row(stem, h, verdict, reason, url=None, award=None, reply=None):
        a = award or {}
        return (now, "ogrants", stem, h, commit, verdict, reason, url, int(a["id"][1:]) if a else None,
                int(a["funder_id"]) if a else None, a.get("funder_award_id") if a else None, endpoint if reply is not None else None, reply)

    out, todo, tot = [], {}, {"records": len(texts), "dns_failed": [], "dead_link": [], "unanswered": [], "stopped_by": None}
    for stem, text in sorted(texts.items()):
        h = proposal_review.text_hash(text)
        last = done.get(stem)
        state = proposal_review.ledger(dec, "ogrants", [stem], h)
        if state != "new":
            continue                                             # a person decided it: theirs, never the job's
        if last is not None and last.content_hash == h:
            continue                                             # its latest answer is for this text (A, B, then A again: asked)
        todo[stem] = (h, front_matter(text))
    if len(todo) > proposal_review.MAX_NEW:
        raise RuntimeError(f"TOO_MANY_NEW: {len(todo)} OGrants records to answer (> {proposal_review.MAX_NEW}): the ledger or the source changed")

    ask_these = {}
    for stem, (h, r) in todo.items():
        why, url = rule(stem, r, served(package_root, standing, stem)[0], url_public)
        if why == NO_DNS:
            tot["dns_failed"].append(stem)                       # no row: tried again tomorrow
        elif why:
            out.append(row(stem, h, "rule", why, url))
        elif not link_ok(url):
            tot["dead_link"].append(stem)                        # no row: tried again tomorrow
        else:
            ask_these[stem] = (h, r, url)

    cands = ogrants_candidates(spark, awards_table, {s: r for s, (h, r, u) in ask_these.items()})
    top = {}
    for stem, (h, r, url) in ask_these.items():
        hints = link_hints(as_list(r.get("link")))
        top[stem] = [c["award_id"] for c in rank([score(r, stem, a, hints, set()) for a in cands[stem]], "ogrants")[:TOP]]
        if not top[stem]:
            out.append(row(stem, h, "none", "no candidate award", url))
    facts = award_facts(spark, awards_table, sorted({g for v in top.values() for g in v}))
    prompts = [("ogrants:" + s, prompt(s, ask_these[s][1], top[s], facts)) for s in sorted(top) if top[s]]
    def usable(k, reply):
        return pick(reply, top[k.split(":", 1)[1]])[0] is not None
    replies, spent, tot["stopped_by"] = ask(spark, prompts, max_usd, endpoint, usable) if prompts else ({}, 0.0, None)
    tot["usd_estimate"] = round(spent, 4)

    picks = {}
    for k, _ in prompts:
        stem = k.split(":", 1)[1]
        g, reason = pick(replies.get(k), top[stem])
        if g is None:
            tot["unanswered"].append(stem)                       # no answer: no row, asked again tomorrow (the alarm)
            continue
        picks[stem] = (g, reason, replies[k])
    chosen = [s for s, (g, _, _) in picks.items() if g != "NONE"]
    keys = [facts[picks[s][0]]["key"] for s in chosen]
    urls = [ask_these[s][2].strip().lower() for s in chosen]
    twice = {key for key in keys if keys.count(key) > 1}
    twice_url = {u for u in urls if urls.count(u) > 1}
    for stem, (g, reason, reply) in sorted(picks.items()):
        h, r, url = ask_these[stem]
        if g == "NONE":
            out.append(row(stem, h, "none", reason, url, reply=reply))
            continue
        a = facts[g]
        if a["key"] in served(package_root, standing, stem)[1]:
            out.append(row(stem, h, "held", "the award already serves a proposal; " + reason, url, a, reply))
        elif a["key"] in twice:
            out.append(row(stem, h, "held", "two records picked this award tonight; " + reason, url, a, reply))
        elif url.strip().lower() in twice_url:
            out.append(row(stem, h, "held", "two records picked this document tonight; " + reason, url, a, reply))
        else:
            out.append(row(stem, h, "link", reason, url, a, reply))
    if out:
        spark.createDataFrame(out, SCHEMA).createOrReplaceTempView("proposal_link_rows")
        spark.sql(f"INSERT INTO {table} ({','.join(COLUMNS)}) SELECT {','.join(COLUMNS)} FROM proposal_link_rows")
    for v in VERDICTS:
        tot[v] = sum(1 for x in out if x[5] == v)
    tot.update(asked=len(prompts), new=len(todo), ogrants_commit=commit)
    return tot


def award_facts(spark, awards_table, ids):
    """{G id: the award's facts as the prompt shows them, plus its key (funder_id, lower number)}."""
    if not ids:
        return {}
    spark.createDataFrame([(int(g[1:]),) for g in ids], "id BIGINT").createOrReplaceTempView("proposal_link_ids")
    out = {}
    for x in spark.sql(AWARD_FACTS.format(awards=awards_table)).collect():
        a = {k: (list(x[k]) if k == "investigators" and x[k] is not None else x[k]) for k in x.asDict()}
        a["id"], a["key"] = "G" + str(x.id), (str(x.funder_id), str(x.funder_award_id or "").strip().lower())
        out[a["id"]] = a
    return out


def unreached(tot):
    """The run's alarm line (the notebook raises it so the failure email goes out), or None."""
    left = [f"{len(tot[k])} {k.replace('_', ' ')}: {', '.join(tot[k][:10])}" for k in ("unanswered",) if tot[k]]
    if tot.get("stopped_by"):
        left.append(tot["stopped_by"])
    return "; ".join(left) or None
