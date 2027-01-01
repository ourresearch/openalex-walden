"""Re-keying of OAI identifiers that carry a platform placeholder host (oxjob #1407).

repo_works is keyed on the OAI header identifier. Installs that never set their repository
identifier emit the platform default, so unrelated journals emit identical ids
(`oai:ojs.pkp.sfu.ca:article/1` from 198 endpoints) and apply_changes keeps one record per id.
Measured 2026-09-28: 335 endpoints, 1,267,040 harvested records collapsing onto 886,136 ids,
~335K distinct records lost.

The fix: an id whose host is one of DEFAULT_OAI_HOSTS gets the endpoint's own host instead (the
lowercased host of its registered pmh_url, ENDPOINT_REGISTRY_TABLE):

    oai:ojs.pkp.sfu.ca:article/1  --(endpoint https://et.ippt.pan.pl/index.php/index/oai)-->
    oai:et.ippt.pan.pl:article/1

Automatic for every endpoint except oai_ids_excluded.PLACEHOLDER_REKEY_EXCLUDED_ENDPOINTS (TEMPORARY:
the endpoints whose placeholder records were already stored on 2026-09-30; re-keying their new
harvests would split them until Phase B moves their stored keys). Every other id passes through
unchanged. The host follows the pmh_url: an endpoint that moves domain re-keys, exactly as a
correctly configured install's own ids do when it moves.

`keep_placeholder_host` (rekey_native_id_sql, default false) keeps the placeholder inside the new
host part -- oai:<id_host>/<placeholder>:<local> -- for aggregators that re-emit two placeholder
hosts with the same local ids for different articles (LA Referencia); Phase B needs it.

ONE implementation, imported by every call site (Repo.py, RepoBackfill.py). A gate that
disagrees between call sites splits one record across two keys (the #801 lesson), so nothing may
re-type this expression inline.

Hosts were chosen from data, not a guess list (oxjob #1407 EXPLORE §3): for every OAI host,
the ids harvested by 2+ endpoints were checked for identical titles. These four sit at
93-100% different titles; genuinely shared hosts (hal, arxiv.org) sit at ~0.3%, and nothing
falls in between. Adding a host here re-keys every record carrying it: size it first.

EMPTY host (oxjob #3031): an install whose Identify leaves <repositoryIdentifier> blank emits
`oai::<local>` (`oai::1002`, `oai::article/10`). _HOST_RE needs a non-empty host, so Phase A never
saw these, and every new endpoint emitting them collided: on 2026-12-06, 119 endpoints first
harvested after Phase A went live (mostly OJS journals registered 4-6 Oct) had 25,903 such ids, and
~18K of them were not kept in repo_works under their own endpoint (`oai::article/10` comes from
dozens of journals). They are re-keyed exactly like a placeholder host:

    oai::1002  --(endpoint repositorio.unicamp.br/oai/tese/oai.asp, UNICAMP theses)-->  oai:repositorio.unicamp.br:1002

on every endpoint except oai_ids_excluded.EMPTY_HOST_REKEY_EXCLUDED_ENDPOINTS (the 150 endpoints that
had harvested or stored an `oai::` id on 2026-12-06; permanent, for the reason the placeholder list
is) and any endpoint on the same key host as one of them (empty_host_endpoints).

BARE GUID on AVESIS (oxjob #2705): AVESIS, the research system of ~55 Turkish universities (one vendor,
one host per university, avesis.<uni>.edu.tr), sends a bare GUID as the OAI header identifier, and
gives a publication shared by several universities ONE GUID in every university's feed. Keyed on the
bare GUID, repo_works kept one university's copy and dropped the others (2026-12-14: 3,819,010
copies over 55 feeds, 311,019 dropped). A bare GUID from an endpoint whose key host is an AVESIS host
(AVESIS_HOST_RE) is keyed on that host:

    001931f3-a948-4ab0-8937-b84d503dd085  --(endpoint avesis.ebyu.edu.tr/api/oai2)-->
    oai:avesis.ebyu.edu.tr:001931f3-a948-4ab0-8937-b84d503dd085

on every AVESIS endpoint, no exclusion list: the copies stored under the bare GUID keep their row
(it is never written again), and the copies it dropped are replayed once (RepoReparse, a
native_ids_table) with pins to the work holding the same publication (oxjob #2705 PLAN.md). A bare
GUID on any other endpoint passes through unchanged.

BARE LOCAL ID on a moved Greenstone feed (oxjob #1287, ZD 29250): Greenstone 3's OAI server sends the bare
<collection>:<document> as the header identifier, where the same library's Greenstone 2 server sent
oai:<repositoryIdentifier>:<collection>:<document>. IB Digital (endpoint 09f01b83e11a72aac7b, S4306400044) moved
from one to the other: its stored records are oai:ibdigital.uib.cat:medicinaBalear:Medicina_Balear_2020_v35_n1p016,
the new server sends medicinaBalear:Medicina_Balear_2020_v35_n1p016, and its Identify still names
repositoryIdentifier ibdigital.uib.cat. Keyed as sent, every record would come back as a first sight under a new
key: the location matcher would have to find each one's work again (bellpuig's 733 issues changed their first
creator, so their title keys changed too), the old copy with its dead link would stay beside it, and a bare
collection:document id could collide with another Greenstone 3 library's (repo_works is keyed on native_id alone).
On the endpoints in BARE_LOCAL_ID_ENDPOINTS an id without the oai: scheme takes the prefix the old server gave:

    medicinaBalear:Medicina_Balear_2020_v35_n1p016  --(endpoint 09f01b83e11a72aac7b)-->
    oai:ibdigital.uib.cat:medicinaBalear:Medicina_Balear_2020_v35_n1p016

so a record the old server sent updates its stored row in place, keeps its work (location_work_ids) and gains the
new server's working links. Measured on the new feed's whole ListRecords walk (20 Dec 2026, 46,485 live records):
29,054 re-keyed ids are stored records, 17,431 are new. An id that already has the oai: scheme, and every id on any
other endpoint, passes through unchanged. Revert: empty BARE_LOCAL_ID_ENDPOINTS (records harvested meanwhile keep
the prefixed key; the bare key would be a new record).

SINAWEB id (oxjob #4515, ZD 31939): Sinaweb, the platform of ~2,400 Iranian journals (one install per journal host),
sends oai:article_<N> as the header identifier: no host at all, and <N> is the install's own article number, so two
journals' feeds send the same ids for different articles (repo_works is keyed on native_id alone). It is keyed on the
endpoint's host, exactly like an empty host:

    oai:article_31019  --(endpoint https://jrrs.mui.ac.ir/oai, Journal of Research in Rehabilitation Sciences)-->
    oai:jrrs.mui.ac.ir:article_31019

on every endpoint with a usable host, no exclusion list: on 1 Jan 2027 repo_works held 0 ids of this shape and the
registry 0 Sinaweb feeds, so no stored record changes key. Repo.py builds the record's page from this key
(SINAWEB_URLS_EXPR); a Sinaweb record names no URL of its own. Revert: drop the Sinaweb arm here and in
with_rekeyed_native_id (records harvested meanwhile keep the host key; the bare key would be a new record).
"""

import re

import pyspark.sql.functions as F

DEFAULT_OAI_HOSTS = (
    "ojs.pkp.sfu.ca",       # OJS 2 default
    "generic.eprints.org",  # EPrints default
    "localhost",            # DSpace (and some OJS) with an unset dspace.hostname
    "ojs.localhost",        # OJS installs configured against localhost
)

from openalex.dlt.oai_ids_excluded import (
    EMPTY_HOST_REKEY_EXCLUDED_ENDPOINTS, PLACEHOLDER_REKEY_EXCLUDED_ENDPOINTS)

ENDPOINT_REGISTRY_TABLE = "openalex_sources.public.oai_pmh_endpoint"

# Java regex, case-insensitive on the "oai:" scheme and the host. No backslashes on purpose:
# these strings are embedded in Spark SQL literals from Python notebooks, where escape
# handling differs between f-strings, SQL cells and spark.sql().
_HOST_RE = "(?i)^oai:([^:]+):"
# The local part after an empty OR non-empty host (oxjob #3031): for oai:<host>:<local> it is the
# same as with [^:]+ (the host holds no ':'), and it also reads oai::<local>.
_LOCAL_RE = "(?i)^oai:[^:]*:(.*)$"
_EMPTY_HOST_RE = "(?i)^oai::"
# oxjob #2705: a bare GUID (8-4-4-4-12 hex digits, nothing else) and an AVESIS key host (avesis.<uni>.edu.tr). Both
# are read by Spark (Java regex) and by Python's re alike: no backslashes, no flags.
_BARE_GUID_RE = "^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$"
AVESIS_HOST_RE = "^avesis([.][a-z0-9-]+)+$"
# oxjob #4515: a Sinaweb header id, oai:article_<N> (no host). Read by Spark and by Python alike: no backslashes, no flags.
SINAWEB_ID_RE = "^oai:article_[0-9]+$"
# oxjob #1287: {endpoint_id: the repositoryIdentifier its old server put in front of each id}; see the module docstring.
BARE_LOCAL_ID_ENDPOINTS = {
    "09f01b83e11a72aac7b": "ibdigital.uib.cat",  # IB Digital (S4306400044): Greenstone 2 CGI -> Greenstone 3 oaiserver
}
_OAI_SCHEME_RE = "(?i)^oai:"

# What may appear inside the endpoint -> host map.
_ENDPOINT_ID_PY = re.compile(r"^[A-Za-z0-9_-]+$")
_ID_HOST_PY = re.compile(r"^[a-z0-9-]+([.][a-z0-9-]+)+(/[a-z0-9._~-]+)*$")
_URL_HOST_RE = "^[A-Za-z][A-Za-z0-9+.-]*://([^/:?#]+)"
_URL_PATH_RE = "^[A-Za-z][A-Za-z0-9+.-]*://[^/?#]*([^?#]*)"


def _sql_str_list(values):
    return ", ".join("'" + v + "'" for v in values)


def oai_host_sql(id_sql):
    """SQL: the lowercased host of an OAI identifier ('' when it is not oai:<host>:<local>)."""
    return f"lower(regexp_extract({id_sql}, '{_HOST_RE}', 1))"


def is_placeholder_id_sql(id_sql):
    """SQL predicate: the id's host is one of DEFAULT_OAI_HOSTS."""
    return f"{oai_host_sql(id_sql)} IN ({_sql_str_list(DEFAULT_OAI_HOSTS)})"


def is_empty_host_id_sql(id_sql):
    """SQL predicate: the id is oai::<local>, an install with a blank repositoryIdentifier (oxjob #3031)."""
    return f"coalesce({id_sql} RLIKE '{_EMPTY_HOST_RE}', false)"


def is_bare_guid_id_sql(id_sql):
    """SQL predicate: the id is a bare GUID, as AVESIS sends it (oxjob #2705)."""
    return f"coalesce({id_sql} RLIKE '{_BARE_GUID_RE}', false)"


def is_sinaweb_id_sql(id_sql):
    """SQL predicate: the id is oai:article_<N>, as Sinaweb sends it (oxjob #4515)."""
    return f"coalesce({id_sql} RLIKE '{SINAWEB_ID_RE}', false)"


def is_guid_keyed_host_py(id_host):
    """The endpoints whose bare GUIDs are keyed on their host (oxjob #2705): an AVESIS key host."""
    return bool(id_host) and re.match(AVESIS_HOST_RE, id_host) is not None


def rekey_native_id_sql(id_sql, id_host_sql, keep_placeholder_sql="false"):
    """SQL: the re-keyed native_id. Unchanged unless the host is a placeholder or empty, or the id is a bare
    GUID (oxjob #2705) or a Sinaweb id (oxjob #4515), AND id_host is set. Which endpoints get an id_host for which
    kind is the caller's (with_rekeyed_native_id). A bare GUID has no host to keep and is the whole local part; a
    Sinaweb id's local part is what follows 'oai:'."""
    return (
        f"CASE WHEN {id_host_sql} IS NOT NULL AND {id_host_sql} <> '' "
        f"AND ({is_placeholder_id_sql(id_sql)} OR {is_empty_host_id_sql(id_sql)} OR {is_bare_guid_id_sql(id_sql)} "
        f"OR {is_sinaweb_id_sql(id_sql)}) "
        f"THEN concat('oai:', {id_host_sql}, "
        f"CASE WHEN coalesce({keep_placeholder_sql}, false) AND {oai_host_sql(id_sql)} <> '' "
        f"THEN concat('/', {oai_host_sql(id_sql)}) ELSE '' END, "
        f"':', CASE WHEN {is_bare_guid_id_sql(id_sql)} THEN {id_sql} "
        f"WHEN {is_sinaweb_id_sql(id_sql)} THEN substring({id_sql}, 5) "
        f"ELSE regexp_extract({id_sql}, '{_LOCAL_RE}', 1) END) "
        f"ELSE {id_sql} END"
    )


def bare_local_id_prefixed_sql(id_sql, endpoint_sql, prefixes=None):
    """SQL: id_sql with its old server's prefix when the endpoint is in `prefixes` (default BARE_LOCAL_ID_ENDPOINTS,
    oxjob #1287) and the id lacks the oai: scheme; NULL otherwise (so the caller coalesces it with its own key)."""
    prefixes = BARE_LOCAL_ID_ENDPOINTS if prefixes is None else prefixes
    if not prefixes:
        return "CAST(NULL AS STRING)"
    assert all(_ENDPOINT_ID_PY.match(e) and _ID_HOST_PY.match(p) for e, p in prefixes.items()), prefixes
    prefix = "CASE " + " ".join(f"WHEN {endpoint_sql} = '{e}' THEN '{p}'" for e, p in sorted(prefixes.items())) + " END"
    # concat() is NULL when the endpoint has no prefix; each prefix is named once
    return (f"CASE WHEN {id_sql} <> '' AND NOT ({id_sql} RLIKE '{_OAI_SCHEME_RE}') "
            f"THEN concat('oai:', {prefix}, ':', {id_sql}) END")


def prefix_bare_local_id_sql(id_sql, endpoint_sql, prefixes=None):
    """SQL: id_sql, prefixed as bare_local_id_prefixed_sql says, else unchanged (NULL and '' too). The SQL twin of
    prefix_bare_local_id_py (warehouse check: tests/test_oai_ids.py warehouse_check_sql)."""
    return f"coalesce({bare_local_id_prefixed_sql(id_sql, endpoint_sql, prefixes)}, {id_sql})"


def pmh_url_id_host_sql(pmh_url_sql):
    """SQL: the id_host for an endpoint's pmh_url. See pmh_url_id_host_py; the two must agree."""
    u = f"trim({pmh_url_sql})"
    host = f"regexp_replace(lower(regexp_extract({u}, '{_URL_HOST_RE}', 1)), '^www[.]', '')"
    install = (f"lower(regexp_replace(regexp_extract(regexp_extract({u}, '{_URL_PATH_RE}', 1), "
               f"'(?i)^(.*?)/index[.]php(/|$)', 1), '^/+|/+$', ''))")
    return f"concat({host}, CASE WHEN {install} <> '' THEN concat('/', {install}) ELSE '' END)"


def endpoint_hosts(pmh_urls, excluded=PLACEHOLDER_REKEY_EXCLUDED_ENDPOINTS):
    """{endpoint_id: host} for re-keying, from (endpoint_id, pmh_url) pairs.

    Left out (their ids stay unchanged): excluded endpoints; any endpoint on the same host as an
    excluded one, since it serves the same install whose records are stored under the placeholder
    keys (a set-scoped endpoint split off an install-wide one, oxjob #1418); and endpoints whose
    pmh_url yields no usable host.
    """
    pairs = [(e, pmh_url_id_host_py(u)) for e, u in pmh_urls]
    held_hosts = {h for e, h in pairs if e in excluded and h}
    return {e: h for e, h in pairs
            if e not in excluded and _ENDPOINT_ID_PY.match(e or "")
            and h and _ID_HOST_PY.match(h) and h not in held_hosts}


def empty_host_endpoints(hosts, excluded=EMPTY_HOST_REKEY_EXCLUDED_ENDPOINTS):
    """The part of `hosts` ({endpoint_id: host}, endpoint_hosts) that also re-keys EMPTY-host ids
    (oai::<local>, oxjob #3031). Left out: the endpoints whose oai:: records were already harvested
    or stored (EMPTY_HOST_REKEY_EXCLUDED_ENDPOINTS), and any endpoint on the same key host as one of
    them (it serves the same install, whose records sit under the oai:: keys; same rule as
    endpoint_hosts). Their placeholder-host ids still re-key as before.
    """
    held_hosts = {h for e, h in hosts.items() if e in excluded}
    return {e: h for e, h in hosts.items() if e not in excluded and h not in held_hosts}


def read_endpoint_hosts(spark, table=ENDPOINT_REGISTRY_TABLE):
    """endpoint_hosts() over the endpoint registry, read once (a few thousand rows). Fails loudly if
    the registry can't be read: running without it would store new records under placeholder keys."""
    return endpoint_hosts((r.id, r.pmh_url) for r in spark.read.table(table).select("id", "pmh_url").collect())


def with_rekeyed_native_id(df, hosts, endpoint_col, raw_id_col="oai_identifier"):
    """Set native_id from `raw_id_col`, re-keyed with `hosts` ({endpoint_id: host},
    read_endpoint_hosts). The raw id stays in `raw_id_col` for code that parses the OAI host.

    The map is a literal, looked up only for placeholder, empty-host, (AVESIS) bare-GUID and Sinaweb ids: in a
    streaming query this is a plain projection, so it never changes the query's stateful plan (checked
    against an existing dropDuplicates checkpoint on Spark 4.2), and registry changes apply from the
    next update.

    oxjob #1287: an id without the oai: scheme on a BARE_LOCAL_ID_ENDPOINTS endpoint takes its old server's prefix
    (bare_local_id_prefixed_sql, read from the raw id; none of the re-keys here touches an id without the scheme, so
    the two never both apply).
    """
    raw = F.col(raw_id_col)
    bare = F.expr(bare_local_id_prefixed_sql(f"`{raw_id_col}`", f"`{endpoint_col}`"))
    if not hosts:
        return df.withColumn("native_id", F.coalesce(bare, raw))
    # One string literal that Spark folds into one map, not two arrays of ~28K literal terms: the driver spent ~4 min building
    # and analysing those in each of three Repo flows, one flow at a time (oxjob #2198). endpoint_hosts() admits no ',' or ':'.
    pairs = [f"{k}:{hosts[k]}" for k in sorted(hosts)]
    assert not any(p.count(":") != 1 or "," in p for p in pairs), "an endpoint id or host holds ',' or ':'"
    host_map = F.str_to_map(F.lit(",".join(pairs)), F.lit(","), F.lit(":"))
    host_of_endpoint = F.try_element_at(host_map, F.col(endpoint_col))
    # oxjob #3031: empty-host ids (oai::<local>) take the same host, except on the endpoints that
    # empty_host_endpoints() holds back (a short literal list, a few hundred ids at most).
    held = sorted(set(hosts) - set(empty_host_endpoints(hosts)))
    empty_ok = F.expr(is_empty_host_id_sql(f"`{raw_id_col}`"))
    if held:
        empty_ok = empty_ok & ~F.coalesce(F.col(endpoint_col).isin(held), F.lit(False))
    # oxjob #2705: a bare GUID takes the host when the endpoint's key host is an AVESIS host (AVESIS_HOST_RE, read from
    # the same map, so a new AVESIS feed is keyed from its first harvest; no exclusion list).
    guid_ok = F.expr(is_bare_guid_id_sql(f"`{raw_id_col}`")) & F.coalesce(host_of_endpoint.rlike(AVESIS_HOST_RE), F.lit(False))
    # oxjob #4515: a Sinaweb id (oai:article_<N>) takes the host on every endpoint in the map (no exclusion list: none
    # was stored before this rule).
    sinaweb_ok = F.expr(is_sinaweb_id_sql(f"`{raw_id_col}`"))
    id_host = (F.when(F.expr(is_placeholder_id_sql(f"`{raw_id_col}`")), host_of_endpoint)
                .when(empty_ok, host_of_endpoint)
                .when(guid_ok, host_of_endpoint)
                .when(sinaweb_ok, host_of_endpoint))
    return (
        df.withColumn("_id_host", id_host)
          .withColumn("native_id", F.coalesce(bare, F.expr(rekey_native_id_sql(f"`{raw_id_col}`", "_id_host"))))
          .drop("_id_host")
    )


# --- pure-Python reference, for tests and for checking the SQL against a warehouse ---------

_HOST_PY = re.compile(r"^oai:([^:]+):", re.IGNORECASE)
_LOCAL_PY = re.compile(r"^oai:[^:]+:(.*)$", re.IGNORECASE | re.DOTALL)


def rekey_native_id_py(native_id, id_host, keep_placeholder_host=False):
    if native_id is None or not id_host:
        return native_id
    if re.match(_BARE_GUID_RE, native_id):  # oxjob #2705: a bare GUID (the caller gives id_host only on AVESIS)
        return f"oai:{id_host}:{native_id}"
    if native_id[:5].lower() == "oai::":  # oxjob #3031: oai::<local>
        return f"oai:{id_host}:{native_id[5:]}"
    if re.match(SINAWEB_ID_RE, native_id):  # oxjob #4515: oai:article_<N>
        return f"oai:{id_host}:{native_id[4:]}"
    m = _HOST_PY.match(native_id)
    if not m or m.group(1).lower() not in DEFAULT_OAI_HOSTS:
        return native_id
    host = f"{id_host}/{m.group(1).lower()}" if keep_placeholder_host else id_host
    return f"oai:{host}:{_LOCAL_PY.match(native_id).group(1)}"


def prefix_bare_local_id_py(native_id, endpoint_id, prefixes=None):
    """oxjob #1287: native_id with its old server's prefix (oai:<repositoryIdentifier>:) when the endpoint is in
    `prefixes` (default BARE_LOCAL_ID_ENDPOINTS) and the id lacks the oai: scheme; otherwise unchanged."""
    prefixes = BARE_LOCAL_ID_ENDPOINTS if prefixes is None else prefixes
    prefix = prefixes.get(endpoint_id) if endpoint_id is not None else None
    if not native_id or not prefix or re.match(r"(?i)^oai:", native_id):
        return native_id
    return f"oai:{prefix}:{native_id}"


def pmh_url_id_host_py(pmh_url):
    """The key host for an endpoint: its pmh_url host (lowercased, no port or leading www.), plus the
    OJS install path when the install does not sit at the root -- the part before /index.php:

        https://et.ippt.pan.pl/index.php/index/oai            -> et.ippt.pan.pl
        https://journals.sbmu.ac.ir/urolj/index.php/index/oai -> journals.sbmu.ac.ir/urolj

    One host can run several independent OJS installs (journals.sbmu.ac.ir: the root plus /aaem,
    /ghfbb, /urolj, ... most on ojs.pkp.sfu.ca), whose article numbers overlap; host alone would
    merge them. Journal-scoped and install-wide URLs of ONE install share the prefix, so they
    still share keys.
    """
    if pmh_url is None:
        return None
    u = pmh_url.strip()
    m = re.match(_URL_HOST_RE, u)
    host = re.sub(r"^www[.]", "", (m.group(1) if m else "").lower())
    path = re.match(_URL_PATH_RE, u)
    path = path.group(1) if path else ""
    i = re.match(r"(?i)^(.*?)/index[.]php(/|$)", path)
    install = (i.group(1) if i else "").strip("/").lower()
    return f"{host}/{install}" if install else host
