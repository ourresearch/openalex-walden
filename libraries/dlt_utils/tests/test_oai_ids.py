"""Tests for the placeholder-host OAI re-key (oxjob #1407), its empty-host extension (oxjob #3031) and the AVESIS
bare-GUID re-key (oxjob #2705), the bare local ids of a moved Greenstone feed (oxjob #1287) and the Sinaweb re-key
(oxjob #4515).

The SQL builders are checked against the pure-Python reference on a warehouse (see
test_sql_matches_reference_cases' docstring); here we pin the reference's behaviour and the
properties a future edit could silently break.
"""

from openalex.dlt.oai_ids import (
    AVESIS_HOST_RE, DEFAULT_OAI_HOSTS, empty_host_endpoints, is_bare_guid_id_sql, is_empty_host_id_sql,
    is_guid_keyed_host_py, is_placeholder_id_sql, pmh_url_id_host_py, pmh_url_id_host_sql, rekey_native_id_py,
    rekey_native_id_sql, BARE_LOCAL_ID_ENDPOINTS, bare_local_id_prefixed_sql, prefix_bare_local_id_py,
    prefix_bare_local_id_sql)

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
    # oxjob #4515: a Sinaweb id (oai:article_<N>, no host) takes the endpoint's host
    ("oai:article_31019", "jrrs.mui.ac.ir", "oai:jrrs.mui.ac.ir:article_31019"),
    ("oai:article_7", "journal.x.org", "oai:journal.x.org:article_7", True),  # no placeholder to keep
    ("oai:article_31019", None, "oai:article_31019"),  # no id_host row
    ("oai:article_31019", "", "oai:article_31019"),
    ("oai:jrrs.mui.ac.ir:article_31019", "jrrs.mui.ac.ir", "oai:jrrs.mui.ac.ir:article_31019"),  # already keyed
    ("oai:article_", "x.org", "oai:article_"),  # no number
    ("oai:article_12a", "x.org", "oai:article_12a"),
    ("oai:article_1/2", "x.org", "oai:article_1/2"),
    ("OAI:ARTICLE_5", "x.org", "OAI:ARTICLE_5"),  # Sinaweb writes it lower case; nothing else is read as one
    ("oai:news_5", "x.org", "oai:news_5"),
    ("xoai:article_5", "x.org", "xoai:article_5"),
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


IBD = "09f01b83e11a72aac7b"  # oxjob #1287: IB Digital, Greenstone 2 -> Greenstone 3
# (native_id, endpoint_id, expected) for the bare-local-id prefix -- also run against the warehouse.
BARE_CASES = [
    ("medicinaBalear:Medicina_Balear_2020_v35_n1p016", IBD,
     "oai:ibdigital.uib.cat:medicinaBalear:Medicina_Balear_2020_v35_n1p016"),  # stored under this key since 2020
    ("bellpuig:Bellpuig_2006_mes10_n00756", IBD, "oai:ibdigital.uib.cat:bellpuig:Bellpuig_2006_mes10_n00756"),
    ("affar:Affar_1981v1pdf", IBD, "oai:ibdigital.uib.cat:affar:Affar_1981v1pdf"),
    ("oai:ibdigital.uib.cat:affar:Affar_1981v1pdf", IBD, "oai:ibdigital.uib.cat:affar:Affar_1981v1pdf"),  # old form kept
    ("OAI:ibdigital.uib.cat:affar:X", IBD, "OAI:ibdigital.uib.cat:affar:X"),  # the scheme is case-insensitive
    ("oai::7", IBD, "oai::7"),  # an oai: id is the other re-keys' business
    ("medicinaBalear:Medicina_Balear_2020_v35_n1p016", "dc6dd39505cdbee5d8e",
     "medicinaBalear:Medicina_Balear_2020_v35_n1p016"),  # another endpoint: unchanged
    ("affar:Affar_1981v1pdf", None, "affar:Affar_1981v1pdf"),
    ("", IBD, ""),
    (None, IBD, None),
    ("oaiaffar:x", IBD, "oai:ibdigital.uib.cat:oaiaffar:x"),  # 'oai' without the colon is not the scheme
]


def test_bare_local_id_cases():
    for nid, ep, expected in BARE_CASES:
        assert prefix_bare_local_id_py(nid, ep) == expected, (nid, ep)


def test_bare_local_id_is_idempotent_and_leaves_other_rekeys_alone():
    for nid, ep, _ in BARE_CASES:
        once = prefix_bare_local_id_py(nid, ep)
        assert prefix_bare_local_id_py(once, ep) == once
    # a prefixed id is never a placeholder, empty-host or bare-GUID id, so the other re-keys never touch it again
    for nid, ep, _ in BARE_CASES:
        once = prefix_bare_local_id_py(nid, ep)
        if once != nid:
            assert rekey_native_id_py(once, "x.org") == once, once


def test_bare_local_id_sql():
    sql = prefix_bare_local_id_sql("nid", "ep")
    assert "\\" not in sql
    for e, p in BARE_LOCAL_ID_ENDPOINTS.items():
        assert sql.count("'" + e + "'") == 1 and sql.count("'" + p + "'") == 1
    assert sql.startswith("coalesce(CASE WHEN nid <> ''") and sql.endswith(", nid)")
    assert prefix_bare_local_id_sql("nid", "ep", prefixes={}) == "coalesce(CAST(NULL AS STRING), nid)"
    # the bare arm reads only the raw id, never the re-keyed native_id (Spark would copy that expression in)
    assert "native_id" not in bare_local_id_prefixed_sql("`oai_identifier`", "`repository_id`")


def test_with_rekeyed_native_id_applies_the_bare_arm():
    """The Spark wiring (stubbed pyspark here): native_id is coalesce(bare arm on the raw id, the re-key)."""
    import inspect
    from openalex.dlt import oai_ids
    src = inspect.getsource(oai_ids.with_rekeyed_native_id)
    assert 'bare_local_id_prefixed_sql(f"`{raw_id_col}`", f"`{endpoint_col}`")' in src
    assert src.count("F.coalesce(bare, ") == 2  # with and without a host map


def test_bare_local_id_endpoints_are_plain():
    import re
    assert BARE_LOCAL_ID_ENDPOINTS == {IBD: "ibdigital.uib.cat"}
    assert all(re.match(r"^[A-Za-z0-9_-]+$", e) and re.match(r"^[a-z0-9.-]+$", p) for e, p in BARE_LOCAL_ID_ENDPOINTS.items())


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
    bare = ",\n  ".join(f"({lit(n)}, {lit(e)}, {lit(w)})" for n, e, w in BARE_CASES)
    return (
        f"SELECT 'rekey' k, nid, got, want, got <=> want ok FROM (SELECT nid, "
        f"{rekey_native_id_sql('nid', 'h', 'k')} got, want FROM VALUES\n  {rows}\n  AS t(nid, h, want, k))\n"
        f"UNION ALL\n"
        f"SELECT 'url', u, got, want, got <=> want FROM (SELECT u, {pmh_url_id_host_sql('u')} got, "
        f"want FROM VALUES\n  {urls}\n  AS t(u, want))\n"
        f"UNION ALL\n"
        f"SELECT 'bare', nid, got, want, got <=> want FROM (SELECT nid, {prefix_bare_local_id_sql('nid', 'ep')} got, "
        f"want FROM VALUES\n  {bare}\n  AS t(nid, ep, want))"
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


def test_sinaweb_ids_take_the_host_on_every_endpoint():
    """oxjob #4515: the Spark wiring gives a Sinaweb id (oai:article_<N>) its endpoint's host, with no exclusion list."""
    import inspect
    import re
    from openalex.dlt import oai_ids
    src = inspect.getsource(oai_ids.with_rekeyed_native_id)
    assert 'sinaweb_ok = F.expr(is_sinaweb_id_sql(f"`{raw_id_col}`"))' in src
    assert ".when(sinaweb_ok, host_of_endpoint)" in src
    assert "\\" not in oai_ids.SINAWEB_ID_RE
    for nid in ("oai:article_1", "oai:article_31019"):
        assert re.match(oai_ids.SINAWEB_ID_RE, nid)
    for nid in ("oai:article_", "oai:x.org:article_1", "oai::article_1", "oai:article_1a", "OAI:ARTICLE_1"):
        assert not re.match(oai_ids.SINAWEB_ID_RE, nid), nid
