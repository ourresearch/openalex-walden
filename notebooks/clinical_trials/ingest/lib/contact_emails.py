"""Contacts' email addresses from registry records, kept internally for author matching (oxjob #3257, for #3260).

Internal only: the rows go to catalog `openalex_restricted` (narrow grants, as authors' emails per seat, #3157), never
to bronze, silver, gold, the index, the snapshot or the API (clinical-trials SCHEMA § 7). The fetchers read them from
each record before they strip its contact details; phone numbers and postal addresses are never read. One row per
(trial, kind, person, place, address). A fetched record's rows replace the rows it had, so an address the registry
removed goes too. Addresses on the delete list (`seat_emails_suppress`, sha256 of the lowercased address) are never
written. Logs print counts only, never an address. Stdlib only, except `write`, which runs on Spark.
"""
import re

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
TABLE = "openalex_restricted.author_emails.clinical_trial_contact_emails"
SUPPRESS = "openalex_restricted.author_emails.seat_emails_suppress"
FIELDS = ["kind", "role", "person_name", "facility", "city", "country", "email"]
DDL = """CREATE TABLE IF NOT EXISTS {t} (
  registry STRING NOT NULL, registration_number STRING NOT NULL,
  kind STRING NOT NULL COMMENT 'central_contact, site_contact, results_contact (ClinicalTrials.gov); contact (ISRCTN)',
  role STRING COMMENT 'role or contact types, as the registry prints them',
  person_name STRING COMMENT 'as the registry prints it (raw_author_name of the same person among investigators)',
  facility STRING, city STRING, country STRING,
  email STRING NOT NULL COMMENT 'lowercased', fetched_at TIMESTAMP NOT NULL, fetch_run_id STRING NOT NULL)
CLUSTER BY (registry, registration_number)
COMMENT 'oxjob #3257: email addresses of trial contacts, for author matching (#3260). Internal only: never served or synced.'"""


def rows(kind, contact, name_key="name", facility=None, city=None, country=None):
    """One row per address in a contact's email field (some hold two)."""
    name = " ".join((contact.get(name_key) or "").split()) or None
    return [dict(kind=kind, role=contact.get("role"), person_name=name, facility=facility, city=city, country=country,
                 email=e.lower()) for e in EMAIL.findall(contact.get("email") or "")]


def dedupe(xs):
    seen, out = set(), []
    for x in xs:
        k = tuple(x[f] for f in FIELDS)
        if k not in seen:
            seen.add(k)
            out.append(x)
    return out


def ctgov(study):
    """A ClinicalTrials.gov study's contact addresses: central contacts, site contacts (with their site) and the
    results point of contact. Officials carry no address in the API. Read before strip_contacts mutates the study."""
    cl = (study.get("protocolSection") or {}).get("contactsLocationsModule") or {}
    out = [r for c in cl.get("centralContacts") or [] for r in rows("central_contact", c)]
    for loc in cl.get("locations") or []:
        for c in loc.get("contacts") or []:
            out += rows("site_contact", c, facility=loc.get("facility"), city=loc.get("city"), country=loc.get("country"))
    poc = ((study.get("resultsSection") or {}).get("moreInfoModule") or {}).get("pointOfContact")
    if poc:  # its "title" is a person's name or a job title
        out += rows("results_contact", poc, name_key="title", facility=poc.get("organization"))
    return dedupe(out)


def write(spark, table, registry, batch, fetched_at, run_id):
    """Replace the rows of every record in `batch` ({registration_number: [rows]}, records with no address included,
    so their old rows go). Returns (records, rows written)."""
    if not table or not batch:
        return 0, 0
    spark.sql(DDL.format(t=table))
    keys = spark.createDataFrame([(registry, n) for n in batch], "registry string, registration_number string")
    keys.createOrReplaceTempView("ce_keys")
    flat = [(registry, n, *[r[f] for f in FIELDS]) for n, rs in batch.items() for r in rs]
    spark.createDataFrame(flat, "registry string, registration_number string, " + ", ".join(f"{f} string" for f in FIELDS)
                          ).createOrReplaceTempView("ce_rows")
    spark.sql(f"""MERGE INTO {table} t USING ce_keys k
      ON t.registry = k.registry AND t.registration_number = k.registration_number WHEN MATCHED THEN DELETE""")
    spark.sql(f"""INSERT INTO {table} SELECT r.*, to_timestamp('{fetched_at.isoformat()}'), '{run_id}'
      FROM ce_rows r LEFT ANTI JOIN {SUPPRESS} s ON s.email_sha256 = sha2(lower(trim(r.email)), 256)""")
    return len(batch), len(flat)
