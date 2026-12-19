"""Tests for the placeholder-host OAI re-key (oxjob #1407), its empty-host extension (oxjob #3031) and the AVESIS
bare-GUID re-key (oxjob #2705).

The SQL builders are checked against the pure-Python reference on a warehouse (see
test_sql_matches_reference_cases' docstring); here we pin the reference's behaviour and the
properties a future edit could silently break.
"""

from openalex.dlt.oai_ids import (
    AVESIS_HOST_RE, DEFAULT_OAI_HOSTS, empty_host_endpoints, is_bare_guid_id_sql, is_empty_host_id_sql,
    is_guid_keyed_host_py, is_placeholder_id_sql, pmh_url_id_host_py, pmh_url_id_host_sql, rekey_native_id_py,
    rekey_native_id_sql)

# (native_id, id_host, expected[, keep_placeholder_host]) -- also run against the warehouse.
CASES = [
    ("oai:ojs.localhost:article/5", "oai.lareferencia.info", "oai:oai.lareferencia.info/ojs.localhost:article/5", True),
    ("oai:OJS.PKP.SFU.CA:article/5", "oai.lareferencia.info", "oai:oai.lareferencia.info/ojs.pkp.sfu.ca:article/5", True),
    ("oai:hal.science:x", "hal.science", "oai:hal.science:x", True),
    ("oai:ojs.pkp.sfu.ca:article/1", "et.ippt.pan.pl", "oai:et.ippt.pan.pl:article/1"),
    ("oai:ojs.pkp.sfu.ca:article/1", "journals.sbmu.ac.ir/urolj", "oai:journals.sbmu.ac.ir/urolj:article/1"),
    ("OAI:OJS.PKP.SFU.CA:article/7", "a.org", "oai:a.org:article/7"),  # case-insensitive host/scheme
    ("oai:generic.eprints.org:21464", "irep.iium.edu.my", "oai:irep.iium.edu.my:21464"),
    ("oai:localhost:123456789/42", "open.uct.ac.za", "oai:open.uct.ac.za:123456789/42"),
    ("oai:ojs.localhost:article/9", "iiste.org", "oai:iiste.org:article/9"),
    ("oai:localhost:a:b:c", "x.org", "oai:x.org:a:b:c"),  # colons in the local part survive
    ("oai:ojs.pkp.sfu.ca:article/1", None, "oai:ojs.pkp.sfu.ca:article/1"),  # no id_host row
    ("oai:ojs.pkp.sfu.ca:article/1", "", "oai:ojs.pkp.sfu.ca:article/1"),
    ("oai:hal.science:hal-0001", "hal.science", "oai:hal.science:hal-0001"),  # not a placeholder
    ("oai:arXiv.org:1234.5678", "export.arxiv.org", "oai:arXiv.org:1234.5678"),
    ("oai:ojs.pkp.sfu.ca.evil.org:article/1", "x.org", "oai:ojs.pkp.sfu.ca.evil.org:article/1"),
    ("oai:notlocalhost:1", "x.org", "oai:notlocalhost:1"),  # exact host match, not substring
    ("urn:ojs.pkp.sfu.ca:article/1", "x.org", "urn:ojs.pkp.sfu.ca:article/1"),
    ("oai:ojs.pkp.sfu.ca", "x.org", "oai:ojs.pkp.sfu.ca"),  # no local part: not an OAI id shape
    (None, "x.org", None),
    # oxjob #3031: empty host (a blank repositoryIdentifier)
    ("oai::1002", "repositorio.unicamp.br", "oai:repositorio.unicamp.br:1002"),
    ("oai::article/10", "journal.x.org/ojs", "oai:journal.x.org/ojs:article/10"),
    ("OAI::77", "a.org", "oai:a.org:77"),  # case-insensitive scheme
    ("oai::a:b", "x.org", "oai:x.org:a:b"),  # colons in the local part survive
    ("oai::7", "agg.org", "oai:agg.org:7", True),  # nothing to keep: no '/' and empty placeholder
    ("oai::1002", None, "oai::1002"),  # no id_host (excluded or held endpoint)
    ("oai::1002", "", "oai::1002"),
    ("oai:x.org:1002", "y.org", "oai:x.org:1002"),  # a real host is never touched
    ("oai:https://x.org/:9", "y.org", "oai:https://x.org/:9"),  # a URL as repositoryIdentifier: host 'https'
    ("oai:1002", "x.org", "oai:1002"),  # one colon: not an OAI id shape
    ("xoai::1", "x.org", "xoai::1"),
    # oxjob #2705: a bare GUID (AVESIS) takes the host it is given; with_rekeyed_native_id gives one only on AVESIS hosts
    ("001931f3-a948-4ab0-8937-b84d503dd085", "avesis.ebyu.edu.tr", "oai:avesis.ebyu.edu.tr:001931f3-a948-4ab0-8937-b84d503dd085"),
    ("001931F3-A948-4AB0-8937-B84D503DD085", "avesis.atauni.edu.tr", "oai:avesis.atauni.edu.tr:001931F3-A948-4AB0-8937-B84D503DD085"),
    ("001931f3-a948-4ab0-8937-b84d503dd085", "avesis.ebyu.edu.tr", "oai:avesis.ebyu.edu.tr:001931f3-a948-4ab0-8937-b84d503dd085", True),
    ("001931f3-a948-4ab0-8937-b84d503dd085", None, "001931f3-a948-4ab0-8937-b84d503dd085"),  # not an AVESIS endpoint
    ("001931f3-a948-4ab0-8937-b84d503dd085", "", "001931f3-a948-4ab0-8937-b84d503dd085"),
    ("001931f3-a948-4ab0-8937-b84d503dd08", "avesis.x.edu.tr", "001931f3-a948-4ab0-8937-b84d503dd08"),  # 11 digits
    ("001931f3-a948-4ab0-8937-b84d503dd0855", "avesis.x.edu.tr", "001931f3-a948-4ab0-8937-b84d503dd0855"),  # 13
    ("{001931f3-a948-4ab0-8937-b84d503dd085}", "avesis.x.edu.tr", "{001931f3-a948-4ab0-8937-b84d503dd085}"),
    ("x001931f3-a948-4ab0-8937-b84d503dd085", "avesis.x.edu.tr", "x001931f3-a948-4ab0-8937-b84d503dd085"),
    ("g01931f3-a948-4ab0-8937-b84d503dd085", "avesis.x.edu.tr", "g01931f3-a948-4ab0-8937-b84d503dd085"),  # not hex
    ("oai:avesis.ebyu.edu.tr:001931f3-a948-4ab0-8937-b84d503dd085", "avesis.ebyu.edu.tr",
     "oai:avesis.ebyu.edu.tr:001931f3-a948-4ab0-8937-b84d503dd085"),  # already keyed
]

URL_CASES = [
    ("https://et.ippt.pan.pl/index.php/index/oai", "et.ippt.pan.pl"),
    ("https://journals.sbmu.ac.ir/urolj/index.php/index/oai", "journals.sbmu.ac.ir/urolj"),
    ("https://journals.sbmu.ac.ir/index.php/index/oai", "journals.sbmu.ac.ir"),
    ("https://id-press.eu/index.php/mjms/oai", "id-press.eu"),  # journal-scoped URL of a root install
    ("https://x.org/Journals/Index.PHP/index/oai/", "x.org/journals"),
    ("https://x.org:8443/ojs/index.php", "x.org/ojs"),
    ("http://repo.x.org/cgi/oai2", "repo.x.org"),  # no /index.php: host only
    ("http://www.polibotanica.mx/index.php/polibotanica/oai", "polibotanica.mx"),
    ("http://dspace.bracu.ac.bd:8080/oai/request", "dspace.bracu.ac.bd"),
    ("  HTTP://Journals.KU.edu/index.php/index/oai ", "journals.ku.edu"),
    ("http://juser.fz-juelich.de/oai2d ", "juser.fz-juelich.de"),
    ("not a url", ""),
    ("https://avesis.ebyu.edu.tr/api/oai2", "avesis.ebyu.edu.tr"),  # oxjob #2705: an AVESIS feed
    ("https://www.avesis.istanbul.edu.tr/api/oai2", "avesis.istanbul.edu.tr"),
]


def _case(c):
    return (c + (False,))[:4]


def test_reference_cases():
    for nid, host, expected, keep in map(_case, CASES):
        assert rekey_native_id_py(nid, host, keep) == expected, (nid, host, keep)


def test_keep_placeholder_host_keeps_two_placeholders_apart():
    """An aggregator's ojs.localhost:X and ojs.pkp.sfu.ca:X are different articles today."""
    a = rekey_native_id_py("oai:ojs.localhost:article/1", "agg.org", True)
    b = rekey_native_id_py("oai:ojs.pkp.sfu.ca:article/1", "agg.org", True)
    assert a != b


def test_url_cases():
    for url, expected in URL_CASES:
        assert pmh_url_id_host_py(url) == expected, url


def test_rekey_is_idempotent():
    """A re-keyed id is never re-keyed again (its host is no longer a placeholder)."""
    for nid, host, _, keep in map(_case, CASES):
        once = rekey_native_id_py(nid, host, keep)
        assert rekey_native_id_py(once, host, keep) == once


def test_sql_names_every_placeholder_host_exactly_once():
    sql = is_placeholder_id_sql("x")
    for h in DEFAULT_OAI_HOSTS:
        assert sql.count("'" + h + "'") == 1


def test_sql_has_no_backslashes():
    """Embedded in Python f-strings and SQL literals alike; escapes would be read differently."""
    assert "\\" not in rekey_native_id_sql("a", "b")
    assert "\\" not in pmh_url_id_host_sql("u")


def test_sql_leaves_id_unchanged_without_id_host():
    sql = rekey_native_id_sql("nid", "h", "k")
    assert sql.startswith("CASE WHEN h IS NOT NULL AND h <> ''")
    assert sql.endswith("ELSE nid END")


def test_sql_matches_reference_cases():
    """Warehouse check of the SQL builder against CASES (run manually; no Spark here):

        python3 -c "from tests.test_oai_ids import warehouse_check_sql; print(warehouse_check_sql())"

    and run the printed SELECT; every row must have ok = true. Last run: 2026-12-14 (oxjob #2705),
    lanes' warehouse, all 41 rekey + 14 url cases ok.
    """
    assert "VALUES" in warehouse_check_sql()


def warehouse_check_sql():
    def lit(v):
        return "CAST(NULL AS STRING)" if v is None else "'" + v.replace("'", "''") + "'"
    rows = ",\n  ".join(f"({lit(n)}, {lit(h)}, {lit(e)}, {str(k).lower()})" for n, h, e, k in map(_case, CASES))
    urls = ",\n  ".join(f"({lit(u)}, {lit(e)})" for u, e in URL_CASES)
    return (
        f"SELECT 'rekey' k, nid, got, want, got <=> want ok FROM (SELECT nid, "
        f"{rekey_native_id_sql('nid', 'h', 'k')} got, want FROM VALUES\n  {rows}\n  AS t(nid, h, want, k))\n"
        f"UNION ALL\n"
        f"SELECT 'url', u, got, want, got <=> want FROM (SELECT u, {pmh_url_id_host_sql('u')} got, "
        f"want FROM VALUES\n  {urls}\n  AS t(u, want))"
    )



def test_endpoint_hosts_skips_excluded_and_unusable():
    from openalex.dlt.oai_ids import endpoint_hosts
    assert endpoint_hosts([("u", "https://journals.sbmu.ac.ir/urolj/index.php/index/oai"),
                           ("r", "https://journals.sbmu.ac.ir/index.php/index/oai"),
                           ("a", "https://journals.sbmu.ac.ir/aaem/index.php/index/oai")],
                          excluded={"r"}) == {"u": "journals.sbmu.ac.ir/urolj", "a": "journals.sbmu.ac.ir/aaem"}
    got = endpoint_hosts([("ep1", "https://www.ET.ippt.pan.pl:443/index.php/index/oai"),
                          ("ep2", "https://x.org/oai"), ("ep3", "not a url"), ("ep4", None),
                          ("bad'id", "https://y.org/oai"),
                          ("ep5", "https://x.org/index.php/journal/oai")], excluded={"ep2"})
    assert got == {"ep1": "et.ippt.pan.pl"}  # ep5 shares ep2's (excluded) install


def test_excluded_endpoints_are_plain_ids():
    from openalex.dlt.oai_ids_excluded import PLACEHOLDER_REKEY_EXCLUDED_ENDPOINTS as E
    import re
    assert E and all(re.match(r"^[A-Za-z0-9_-]+$", e) for e in E)


def test_empty_host_sql_predicate():
    sql = is_empty_host_id_sql("x")
    assert "\\" not in sql and "'(?i)^oai::'" in sql
    assert is_empty_host_id_sql("x") in rekey_native_id_sql("x", "h")


def test_empty_host_endpoints_holds_excluded_and_their_hosts():
    """oxjob #3031: an excluded endpoint and any endpoint on its key host keep their oai:: ids."""
    hosts = {"old": "repo.x.org", "sib": "repo.x.org", "new": "repositorio.unicamp.br", "j": "j.org/ojs"}
    assert empty_host_endpoints(hosts, excluded={"old", "gone"}) == {"new": "repositorio.unicamp.br", "j": "j.org/ojs"}
    assert empty_host_endpoints(hosts, excluded=set()) == hosts
    assert empty_host_endpoints({}, excluded={"old"}) == {}


def test_empty_host_excluded_endpoints():
    from openalex.dlt.oai_ids_excluded import EMPTY_HOST_REKEY_EXCLUDED_ENDPOINTS as E
    import re
    assert len(E) == 150 and all(re.match(r"^[A-Za-z0-9_-]+$", e) for e in E)
    # LA Referencia (UNICAMP's theses, 54K of its oai:: ids) and the Oct OJS wave stay on their stored keys
    assert {"xfaytpa8kuwx8d2xs2dz", "nmls9u4aymqppd5ygcux", "z0d2v3vki7satokjfzg1"} <= E


def test_bare_guid_sql_predicate():
    """oxjob #2705: the bare-GUID test is part of the re-key, has no backslash, and is anchored at both ends."""
    sql = is_bare_guid_id_sql("x")
    assert "\\" not in sql and "RLIKE '^" in sql and "$'" in sql
    assert sql in rekey_native_id_sql("x", "h")


def test_avesis_hosts_only():
    """oxjob #2705: only an AVESIS key host keys bare GUIDs; the 55 harvested on 2026-12-14 all match."""
    for h in ("avesis.ebyu.edu.tr", "avesis.istanbul.edu.tr", "avesis.ncc.metu.edu.tr", "avesis.yeniyuzyil.edu.tr"):
        assert is_guid_keyed_host_py(h), h
    for h in (None, "", "avesis", "avesis.", "xavesis.x.edu.tr", "repo.avesis.edu.tr", "avesis.x.edu.tr/ojs",
              "avesis.x.edu.tr:8080", "AVESIS.x.edu.tr", "zenodo.org"):
        assert not is_guid_keyed_host_py(h), h
    assert "\\" not in AVESIS_HOST_RE


def test_avesis_host_from_pmh_url():
    """The key host read from an AVESIS pmh_url is an AVESIS host, so its bare GUIDs re-key."""
    from openalex.dlt.oai_ids import endpoint_hosts
    hosts = endpoint_hosts([("si69a28cza8z62fxdvua", "https://avesis.ebyu.edu.tr/api/oai2"),
                            ("80e9bf4c68bc87a10ff", "https://repo.example.org/oai")], excluded=set())
    assert {e for e, h in hosts.items() if is_guid_keyed_host_py(h)} == {"si69a28cza8z62fxdvua"}
