"""New proposals for the weekly review (oxjob #2933): every OGrants record and award-naming DataCite "Proposal" deposit not yet decided.

Once a week a scheduled reviewer runs this file, opens each new record's document, finds its award in OpenAlex, adds the links
it confirms to proposals/award_proposals.csv (the next Nightly serves them) and records every record in proposals/decided.csv,
so it never comes back unless its content changes. Steps and rules: proposals/REVIEW.md. Linking without a reviewer failed its
bar on 11 Dec 2026 (2 wrong awards in the test set), so a reviewer reads each document.

  tools/dbx.sh env <Databricks Connect python> lib/proposal_review.py      prints the week's new records as JSON
"""
import csv
import hashlib
import io
import json
import re
import tarfile
from pathlib import Path

DECIDED_COLUMNS = ("source", "source_id", "content_hash", "note")
SOURCES = ("ogrants", "datacite_proposal")
TARBALL = "https://codeload.github.com/weecology/ogrants/tar.gz/refs/heads/main"
DATACITE = "openalex.datacite.datacite_items"
MIN_OGRANTS, MIN_DATACITE, MIN_DECIDED = 500, 250, 800   # on 18 Dec: 553 records, 273 deposits, 828 decided; fewer = a broken read
MAX_NEW = 100                     # new records per source; about 3 arrive a week, so more means the ledger was lost
FRONT_MATTER = re.compile(r"\A\ufeff?---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|\Z)", re.S)
DOI = re.compile(r"10\.[0-9]{4,9}/\S+")


def text_hash(text):
    """16 hex characters of SHA-256: what decided.csv stores, so a record whose text changes comes back."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def read_ogrants(blob):
    """({file stem: front matter text}, commit id) from the repository's .tar.gz, in memory. Nothing in it is parsed or run; a
    file without front matter keeps its whole text, so the reviewer still sees it."""
    records = {}
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r:gz") as tar:
        commit = tar.pax_headers.get("comment", "")             # git archive writes the commit id here
        for m in tar.getmembers():
            parts = m.name.split("/")
            if m.isfile() and len(parts) == 3 and parts[1] == "_grants" and parts[2].endswith(".md"):
                text = tar.extractfile(m).read().decode("utf-8", errors="replace")
                fm = FRONT_MATTER.match(text)
                records[parts[2][:-3]] = fm.group(1) if fm else text
    return records, commit


def datacite_groups(spark, table=DATACITE):
    """{concept DOI: {"dois", "title", "refs"}}: DataCite deposits typed Proposal that name an award number, versions grouped
    under their concept DOI; the title is the earliest version's; refs: sorted "funder | award number" strings."""
    rows = spark.sql(f"""
      SELECT DISTINCT lower(attributes.doi) doi, get(attributes.titles,0).title title, CAST(attributes.created AS STRING) created,
        lower(regexp_replace(get(filter(attributes.relatedIdentifiers, x -> x.relationType='IsVersionOf'
          AND upper(x.relatedIdentifierType)='DOI'),0).relatedIdentifier, '(?i)^(https?://(dx[.])?doi[.]org/|doi:)', '')) concept,
        transform(filter(attributes.fundingReferences, f -> trim(coalesce(f.awardNumber,''))<>''),
          f -> concat(trim(coalesce(f.funderName,'')), ' | ', trim(f.awardNumber))) refs
      FROM {table}
      WHERE lower(trim(attributes.types.resourceType)) IN ('proposal','project proposal','research proposal')
        AND size(filter(attributes.fundingReferences, f -> trim(coalesce(f.awardNumber,''))<>''))>0""").collect()
    return group_versions([(d.doi, d.title, d.created, d.concept, d.refs) for d in rows])


def group_versions(rows):
    """rows (doi, title, created, concept, refs) -> {concept DOI: {"dois", "title" (the earliest version's), "refs"}}."""
    groups = {}
    for doi, title, created, concept, refs in sorted(rows, key=lambda d: (d[2] or "9999", d[0], d[1] or "")):   # earliest first
        concept = concept.strip() if DOI.fullmatch((concept or "").strip()) else doi
        g = groups.setdefault(concept, {"dois": set(), "title": title or "", "refs": set()})
        g["dois"].add(doi)
        g["refs"].update(refs or ())
    return {c: {"dois": sorted(g["dois"] | {c}), "title": g["title"], "refs": sorted(g["refs"])} for c, g in groups.items()}


def datacite_hash(g):
    return text_hash(g["title"] + "\n" + "\n".join(r.lower() for r in g["refs"]))


def source_id(source, sid):
    return str(sid or "").strip().lower() if source == "datacite_proposal" else str(sid or "").strip()


def decided(package_root):
    """{(source, source_id): {content hashes}}: proposals/decided.csv, plus each served record it lacks. A blank hash means
    decided whatever the content (the 4 Dec DataCite review and records served before the ledger kept none)."""
    root, out = Path(package_root) / "proposals", {}
    with open(root / "decided.csv", newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if tuple(row) != DECIDED_COLUMNS or not all(isinstance(v, str) for v in row.values()) \
                    or row["source"] not in SOURCES or not row["source_id"].strip() \
                    or not re.fullmatch(r"[0-9a-f]{16}|", row["content_hash"]):
                raise RuntimeError("DECIDED_ROW_INVALID: " + repr(row))
            out.setdefault((row["source"], source_id(row["source"], row["source_id"])), set()).add(row["content_hash"])
    with open(root / "award_proposals.csv", newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row["source"] in SOURCES:
                out.setdefault((row["source"], source_id(row["source"], row["source_id"])), {""})
    return out


def ledger(dec, source, ids, h):
    """'decided' (listed with this hash or a blank one, under any of its ids), 'changed' (listed with other hashes only) or 'new'."""
    keys = [(source, source_id(source, i)) for i in ids]
    if not any(k in dec for k in keys):
        return "new"
    hs = set().union(*[dec.get(k, set()) for k in keys])
    return "decided" if ("" in hs or h in hs) else "changed"


def new_records(ogrants, groups, dec):
    """The week's records for the reviewer: every OGrants record and DataCite concept not decided. Stops (and the reviewer
    reports it) if a source or the ledger looks broken, rather than show hundreds of old records as new."""
    if len(ogrants) < MIN_OGRANTS or len(groups) < MIN_DATACITE or len(dec) < MIN_DECIDED:
        raise RuntimeError(f"SOURCE_TOO_SMALL: {len(ogrants)} OGrants records, {len(groups)} DataCite proposals, {len(dec)} decided")
    rows = []
    for stem, text in sorted(ogrants.items()):
        h = text_hash(text)
        state = ledger(dec, "ogrants", [stem], h)
        if state != "decided":
            rows.append({"source": "ogrants", "source_id": stem, "content_hash": h, "state": state, "front_matter": text,
                         "file": f"https://github.com/weecology/ogrants/blob/main/_grants/{stem}.md"})
    for concept, g in sorted(groups.items()):
        h = datacite_hash(g)
        state = ledger(dec, "datacite_proposal", g["dois"], h)
        if state != "decided":
            rows.append({"source": "datacite_proposal", "source_id": concept, "content_hash": h, "state": state,
                         "title": g["title"], "refs": g["refs"], "dois": g["dois"], "url": "https://doi.org/" + concept})
    for s in SOURCES:
        n = sum(r["source"] == s for r in rows)
        if n > MAX_NEW:
            raise RuntimeError(f"TOO_MANY_NEW: {n} new {s} records (> {MAX_NEW}): the ledger or the source changed")
    return rows


if __name__ == "__main__":
    import os
    import urllib.request
    from databricks.connect import DatabricksSession
    blob = urllib.request.urlopen(urllib.request.Request(TARBALL, headers={"User-Agent": "OpenAlex walden"}), timeout=120).read()
    ogrants, commit = read_ogrants(blob)
    spark = DatabricksSession.builder.profile(os.environ["DATABRICKS_CONFIG_PROFILE"]).serverless(True).getOrCreate()
    rows = new_records(ogrants, datacite_groups(spark), decided(Path(__file__).resolve().parents[1]))
    print(json.dumps({"ogrants_commit": commit, "records": rows}, indent=1, ensure_ascii=False))
