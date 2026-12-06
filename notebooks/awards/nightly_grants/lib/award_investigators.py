"""Author ids on award investigators (oxjob #1847: grants on author profiles).

Optional input `investigator_authors` (config extra_inputs): openalex.awards.award_investigator_authors, written by the Award
Investigator Authors job (one row per served grant slot; which layers it serves is the job's decision). It needs
`investigator_profiles` (openalex.authors.openalex_authors, the profile table works read) for the author object:
{id, display_name, orcid}, as works' authorships[].author has them (orcid = the profile's curated ORCID, as CreateWorkAuthorships
reads it; oxjob #1847, Rohan + Casey 11-09). Not configured = every `author` is NULL; to_json drops NULL fields, so no content
hash, updated_date or search document moves.

api_payload.sql attaches an author by slot, position AND the names and ORCID as printed (names lower-cased and trimmed, the ORCID
cleaned as the job cleans it): a reordered list or an edited name or ORCID leaves the slot without one, never gives it someone else's.
A profile that is gone attaches nothing.
"""

EMPTY_LINKS = ("SELECT CAST(NULL AS BIGINT) award_id,CAST(NULL AS STRING) slot,CAST(NULL AS INT) position,CAST(NULL AS STRING) given_name,"
               "CAST(NULL AS STRING) family_name,CAST(NULL AS STRING) author_id,CAST(NULL AS STRING) display_name,"
               "CAST(NULL AS STRING) author_orcid,"
               "CAST(NULL AS STRING) grant_orcid WHERE false")


def links_relation(c):
    """{INVESTIGATOR_LINKS}: the served slot -> author rows, with the author as works serve it: id URL, display name, orcid.
    With grant curations (award_curations.py, oxjob #3033) a person's add links their profile to a slot (or to the person
    appended to investigators[]) and a remove takes their profile off the award, the job's link included. One row per slot key
    (api_payload.sql's map key): a curated row before the job's, so the map never holds a key twice."""
    import award_curations
    base = base_links(c)
    parts = award_curations.links_parts(c)
    if not parts:
        return base
    curated, removed = parts
    key = ("concat_ws('|',slot,CAST(position AS STRING),lower(trim(coalesce(family_name,''))),lower(trim(coalesce(given_name,''))),"
           "coalesce(grant_orcid,''))")
    return (f"SELECT award_id,slot,position,given_name,family_name,author_id,display_name,author_orcid,grant_orcid FROM ("
            f"SELECT u.*,row_number() OVER (PARTITION BY award_id,{key} ORDER BY pri) dedupe FROM ("
            f"SELECT x.*,1 pri FROM ({curated}) x UNION ALL "
            f"SELECT j.*,2 FROM ({base}) j LEFT ANTI JOIN {removed} d ON d.award_id=j.award_id AND d.author_id=j.author_id) u"
            f") WHERE dedupe=1")


def base_links(c):
    """The Award Investigator Authors job's links (oxjob #1847), as links_relation served them before grant curations."""
    if not c.has_extra("investigator_authors"):
        return EMPTY_LINKS
    c.require(c.has_extra("investigator_profiles"), "INVESTIGATOR_PROFILES_MISSING")
    c.zero("INVESTIGATOR_AUTHORS_SLOT", "SELECT slot FROM investigator_authors_v WHERE slot IS NULL OR slot NOT IN "
           "('lead_investigator','co_lead_investigator','investigators')")
    return ("SELECT l.award_id,l.slot,l.position,l.given_name,l.family_name,concat('https://openalex.org/A',CAST(p.id AS STRING)) author_id,"
            "p.display_name,p.orcid author_orcid,l.orcid grant_orcid FROM investigator_authors_v l JOIN investigator_profiles_v p ON p.id=l.author_id")
