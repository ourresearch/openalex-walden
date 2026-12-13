"""Contacts' email addresses from registry records, kept internally for author matching (oxjob #3257, for #3260).

Internal only: the rows go to catalog `openalex_restricted` (narrow grants, as authors' emails per seat, #3157), never
to bronze, silver, gold, the index, the snapshot or the API (clinical-trials SCHEMA § 7). The fetchers read them from
each record before they strip its contact details; phone numbers and postal addresses are never read. One row per
(trial, kind, person, place, address). A fetched record's rows replace the rows it had, so an address the registry
removed goes too. Addresses on the delete list (`seat_emails_suppress`, sha256 of the lowercased address) are never
written; #3157's suppress_add.py purges a newly listed address from this table too. Logs print counts only, never an
address. Stdlib only, except `write`, which runs on Spark.
"""
import re

# The same address test as authors/SeatEmailsJats.py's email_re (a TLD of letters, so "x@2.16.840" OIDs stay out)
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
_created = set()


def _rows(kind, role, name, email_field, facility=None, city=None, country=None):
    """One row per address in a contact's email field (some hold two); the name stripped, else as printed. An address
    typed into the name is cut: the delete list is checked against `email` only."""
    name = (name or "").strip()
    if EMAIL.search(name):
        name = EMAIL.sub("", name).strip(" ,;:-<>()")
    name = name or None
    return [dict(kind=kind, role=role, person_name=name, facility=facility, city=city, country=country, email=e.lower())
            for e in EMAIL.findall(email_field or "")]


def _dedupe(xs):
    seen = set()
    return [x for x in xs if not (tuple(x[f] for f in FIELDS) in seen or seen.add(tuple(x[f] for f in FIELDS)))]


def ctgov(study):
    """A ClinicalTrials.gov study's contact addresses: central contacts, site contacts (with their site) and the
    results point of contact, the paths ctgov_fetch.strip_contacts empties. Officials carry no address in the API.
    Read before strip_contacts mutates the study."""
    cl = (study.get("protocolSection") or {}).get("contactsLocationsModule") or {}
    out = [r for c in cl.get("centralContacts") or [] for r in _rows("central_contact", c.get("role"), c.get("name"), c.get("email"))]
    for loc in cl.get("locations") or []:
        for c in loc.get("contacts") or []:
            out += _rows("site_contact", c.get("role"), c.get("name"), c.get("email"),
                         loc.get("facility"), loc.get("city"), loc.get("country"))
    poc = ((study.get("resultsSection") or {}).get("moreInfoModule") or {}).get("pointOfContact")
    if poc:  # its "title" is a person's name or a job title
        out += _rows("results_contact", None, poc.get("title"), poc.get("email"), poc.get("organization"))
    return _dedupe(out)


def isrctn(full):
    """(registration number, rows) for one ISRCTN fullTrial element: its Public contacts' addresses, read before
    isrctn_harvest.clean removes them. Contacts the trialist asked ISRCTN to keep private are never read. The name is
    built as parse_isrctn.person_name builds the investigator's."""
    ns = "{http://www.67bricks.com/isrctn}"
    num = "ISRCTN" + (full.find(ns + "trial").findtext(ns + "isrctn") or "").strip()
    out = []
    for c in full.findall(ns + "contact"):
        cd = c.find(ns + "contactDetails")
        if (c.findtext(ns + "privacy") or "").strip() != "Public" or cd is None:
            continue
        name = " ".join(x.strip() for x in (c.findtext(ns + "forename"), c.findtext(ns + "surname")) if x and x.strip())
        types = ", ".join(x.text.strip() for x in c.iter(ns + "contactType") if x.text and x.text.strip()) or None
        out += _rows("contact", types, name, cd.findtext(ns + "email"), None,
                     (cd.findtext(ns + "city") or "").strip() or None, (cd.findtext(ns + "country") or "").strip() or None)
    return num, _dedupe(out)


def write(spark, table, registry, batch, fetched_at, run_id, done=None):
    """Replace the rows of every record in `batch` ({registration_number: [rows]}, records with no address included,
    so their old rows go); `done` ({"records", "addresses"}) adds the counts. Returns `done`.
    shortcut: a delete then an insert, two commits; a run that dies between them leaves those records without
    addresses until their next fetch (a week at most for a full pull)."""
    done = done if done is not None else {"records": 0, "addresses": 0}
    if not table or not batch:
        return done
    if table not in _created:
        spark.sql(DDL.format(t=table))
        _created.add(table)
    spark.createDataFrame([(registry, n) for n in batch], "registry string, registration_number string"
                          ).createOrReplaceTempView("ce_keys")
    flat = [(registry, n, *[r[f] for f in FIELDS]) for n, rs in batch.items() for r in rs]
    spark.createDataFrame(flat, "registry string, registration_number string, " + ", ".join(f"{f} string" for f in FIELDS)
                          ).createOrReplaceTempView("ce_rows")
    spark.sql(f"""MERGE INTO {table} t USING ce_keys k
      ON t.registry = k.registry AND t.registration_number = k.registration_number WHEN MATCHED THEN DELETE""")
    spark.sql(f"""INSERT INTO {table} SELECT r.*, to_timestamp('{fetched_at.isoformat()}'), '{run_id}'
      FROM ce_rows r LEFT ANTI JOIN {SUPPRESS} s ON s.email_sha256 = sha2(lower(trim(r.email)), 256)""")
    done["records"] += len(batch)
    done["addresses"] += len(flat)
    print(f"  contact emails: {len(flat)} addresses for {len(batch)} records (internal table)")
    return done
