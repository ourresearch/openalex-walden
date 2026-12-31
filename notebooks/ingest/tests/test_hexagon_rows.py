"""oxjob #2989: Hexagon's works API records -> hexagon_parsed rows.

Hexagon.py holds a pure-Python block (hexagon_row, fetch_all, licence). Plain Python, no Spark: cut the block out of the
notebook and run it on records shaped like Hexagon's API (v1.13.0-beta, read 5 Dec 2026).
"""
import copy
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
START = "# --- hexagon rows block (oxjob #2989): start."
END = "# --- hexagon rows block (oxjob #2989): end ---"


def _ns():
    text = (INGEST / "Hexagon.py").read_text()
    body = text[text.index(START):text.index(END)].split("\n", 1)[1]
    ns = {}
    exec("import time\n" + body, ns)
    return ns


NS = _ns()

# the paper in oxjob #2989's example (Hexagon 2611.00953), as the API listed it on 5 Dec 2026
KOMINERS = {
    "identifier": "2611.00953",
    "title": "Kim's universal octonary form over real quadratic orders",
    "abstract": "Let \\(R\\) be a real quadratic order with fundamental totally positive unit \\(\\varepsilon\\). ...",
    "subject": "math.NT", "authorshipMode": "no-human-author-claimed", "humanUnderstanding": "all",
    "sponsorUserId": "user_x", "submittingOrganizationId": None, "sponsorName": "Scott Kominers",
    "orcid": "0000-0002-7608-6619", "status": "published", "createdAt": "2026-11-23 20:40:16",
    "publishedAt": "2026-11-23T22:24:42.181Z", "versionNumber": 1, "versionCreatedAt": "2026-11-23 20:40:16",
    "comments": None, "pageCount": 7, "doi": None, "arxivId": None, "license": "CC BY 4.0",
    "tags": ["universal quadratic forms"], "crossListSubjects": [],
    "authors": [{"id": "e", "name": "Scott Kominers", "orcid": "0000-0002-7608-6619",
                 "affiliation": "Harvard University and a16z Frontier Research", "claimed": 0,
                 "contributorKind": "person", "organizationId": None, "organizationSlug": None}],
    "mscCodes": ["11E12", "11R11"], "tools": [{"provider": "OpenAI", "name": "Dot", "version": "Mira Dot"}],
    "id": "hexagon:2611.00953v1",
    "links": {"record": "https://hexagonmath.org/abs/2611.00953v1", "pdf": "https://hexagonmath.org/pdf/2611.00953v1"},
}


def rec(**kw):
    r = copy.deepcopy(KOMINERS)
    r.update(kw)
    return r


def test_example_paper():
    row = NS["hexagon_row"](rec())
    assert row["native_id"] == "hexagon:2611.00953"
    assert row["ids"] == [{"id": "2611.00953", "namespace": "hexagon", "relationship": "self"}]
    assert row["raw_native_type"] == "preprint" and row["version"] == "submittedVersion" and row["is_oa"] is True
    assert row["license"] == "cc-by"
    assert row["published_date"] == "2026-11-23" and row["created_date"] == "2026-11-23"
    assert row["authors"] == [{"given": None, "family": None, "name": "Scott Kominers", "orcid": "0000-0002-7608-6619",
                               "affiliations": [{"name": "Harvard University and a16z Frontier Research",
                                                 "department": None, "ror_id": None}], "is_corresponding": None}]
    assert row["urls"] == [{"url": "https://hexagonmath.org/2611.00953", "content_type": "html"},
                           {"url": "https://hexagonmath.org/pdf/2611.00953", "content_type": "pdf"}]
    assert row["endpoint_id"] == "hexagon"
    # AI disclosure kept, in hx_ columns only
    assert row["hx_authorship_mode"] == "no-human-author-claimed" and row["hx_human_understanding"] == "all"
    assert row["hx_tools"] == [{"provider": "OpenAI", "name": "Dot", "version": "Mira Dot"}]
    # TeX kept as Hexagon writes it (arXiv's records keep theirs)
    assert row["abstract"].startswith("Let \\(R\\)")


def test_columns_match_rows():
    row = NS["hexagon_row"](rec())
    assert NS["COLUMNS"] == list(row.keys())


@pytest.mark.parametrize("label,expected", [
    ("CC BY 4.0", "cc-by"), ("CC BY-SA 4.0", "cc-by-sa"), ("CC0 1.0", "public-domain"), ("CC BY-NC-ND 4.0", "cc-by-nc-nd"),
    ("cc by-nc 4.0", "cc-by-nc"), ("CC BY-ND-NC 4.0", "cc-by-nc-nd"), ("All rights reserved", None), (None, None), ("", None),
    ("CC BY", "cc-by"), ("CC0", "public-domain"),
    # a part we can't read may be a restriction: no licence, never a wider one
    ("CC BY–NC 4.0", None), ("CC BY 4.0 + no AI", None), ("CC BY-NC-XX 4.0", None), ("CC0-like", None),
    ("HEX 1.0", None), ("HEX NOAI 1.0", None),  # they let Hexagon distribute the paper, not readers reuse it (#3837)
])
def test_licence(label, expected):
    assert NS["licence"](label) == expected


def _rows(*labels):
    return [NS["hexagon_row"](rec(identifier=f"2612.{i:05d}", license=x)) for i, x in enumerate(labels)]


def test_a_new_licence_label_is_counted_not_fatal():
    rows = _rows(*["HEX 2.0"] * 9, "HEX 1.0", "HEX NOAI 1.0", "CC BY 4.0")
    assert NS["unknown_licences"](rows) == {"HEX 2.0": 9}
    assert [r["license"] for r in rows if r["hx_license"] == "HEX 2.0"] == [None] * 9
    NS["check_licences_kept"](rows, {"hexagon:2612.00011": "cc-by"})  # the paper with a licence keeps it


def test_changed_licences_stop_the_run():
    stored = {f"hexagon:2612.{i:05d}": "cc-by" for i in range(400)}
    stored.update({f"hexagon:2612.{i:05d}": "public-domain" for i in range(400, 420)})
    same = ["CC BY 4.0"] * 400 + ["CC0 1.0"] * 20
    check = NS["check_licences_kept"]
    check(_rows(*same), stored)
    check(_rows(*["HEX 1.0"] * 20, *same[20:]), stored)  # 20 of 400 authors changed their mind
    for labels in (["Attribution (v4)"] * 400 + same[400:],    # a new label format
                   ["HEX 1.0"] * 400 + same[400:],             # a bad default
                   ["CC BY-NC 4.0"] * 400 + same[400:],        # another licence, not a lost one
                   same[:400] + ["Public Domain"] * 20):       # a rare label renamed: under 5% of all papers
        with pytest.raises(NS["ShapeError"]):
            check(_rows(*labels), stored)


def test_withdrawn_keeps_record_without_pdf():
    row = NS["hexagon_row"](rec(status="withdrawn"))
    assert row["urls"] == [{"url": "https://hexagonmath.org/2611.00953", "content_type": "html"}]
    assert row["is_oa"] is True and row["hx_status"] == "withdrawn"


@pytest.mark.parametrize("arxiv,key", [
    ("2612.01111", "arXiv:2612.01111"), ("2612.01111v3", "arXiv:2612.01111"), ("arXiv:2311.15883", "arXiv:2311.15883"),
    ("math/0601001", "arXiv:math/0601001"), ("Math/0601001v2", "arXiv:math/0601001"), ("not an id", None), (None, None),
    ("", None),
])
def test_arxiv_id(arxiv, key):
    ids = NS["hexagon_row"](rec(arxivId=arxiv))["ids"]
    got = [i["id"] for i in ids if i["namespace"] == "arxiv"]
    assert got == ([key] if key else [])


def test_doi_kept_but_not_an_id():
    # a DOI binds on its own, so Hexagon's (none yet) waits in hx_doi until we know a depositor cannot set it
    row = NS["hexagon_row"](rec(doi="https://doi.org/10.99999/HEXAGON.2611.00953"))
    assert row["native_id"] == "hexagon:2611.00953"
    assert [i for i in row["ids"] if i["namespace"] == "doi"] == []
    assert row["hx_doi"] == "https://doi.org/10.99999/HEXAGON.2611.00953"


def test_author_details():
    r = rec(authors=[
        {"name": "  Ana   Ruiz ", "orcid": "https://orcid.org/0000-0002-1825-009x", "affiliation": None,
         "contributorKind": "person"},
        {"name": "Anthropic", "orcid": None, "affiliation": None, "contributorKind": "organization"},
        {"name": "", "orcid": "bad", "affiliation": "x", "contributorKind": "person"},
    ])
    row = NS["hexagon_row"](r)
    assert [a["name"] for a in row["authors"]] == ["Ana Ruiz", "Anthropic"]
    assert row["authors"][0]["orcid"] == "0000-0002-1825-009X" and row["authors"][0]["affiliations"] == []
    assert row["hx_contributor_kinds"] == ["person", "organization", "person"]


@pytest.mark.parametrize("stamp,day", [
    ("2026-12-05 18:16:42", "2026-12-05"),  # no zone: UTC
    ("2026-11-23T22:24:42.181Z", "2026-11-23"),
    ("2026-12-05T23:30:00-02:00", "2026-12-06"),  # an offset is converted to the UTC day
])
def test_published_date_is_the_utc_day(stamp, day):
    assert NS["hexagon_row"](rec(publishedAt=stamp))["published_date"] == day


@pytest.mark.parametrize("stamp", [None, "", "23 Nov 2026"])
def test_published_date_missing_or_odd_stops(stamp):
    with pytest.raises(NS["ShapeError"]):
        NS["hexagon_row"](rec(publishedAt=stamp))


@pytest.mark.parametrize("change", [
    {"status": "removed"}, {"identifier": "hexagon:2611.00953v1"}, {"title": "   "}, {"authors": "Scott Kominers"},
])
def test_shape_changes_stop(change):
    with pytest.raises(NS["ShapeError"]):
        NS["hexagon_row"](rec(**change))


@pytest.mark.parametrize("field", ["publishedAt", "license", "authors"])
def test_missing_required_field_stops(field):
    r = rec()
    del r[field]
    with pytest.raises(NS["ShapeError"]):
        NS["hexagon_row"](r)


def test_missing_optional_fields_pass():
    r = rec()
    for k in ("authorshipMode", "humanUnderstanding", "tools", "mscCodes", "arxivId", "doi", "abstract", "pageCount"):
        del r[k]
    row = NS["hexagon_row"](r)
    assert row["hx_authorship_mode"] is None and row["hx_tools"] == [] and row["abstract"] is None


def test_odd_value_types_are_cast():
    row = NS["hexagon_row"](rec(pageCount=7.0, tools=[{"provider": "OpenAI", "name": "Dot", "version": 5}]))
    assert row["hx_page_count"] == 7 and row["hx_tools"][0]["version"] == "5"


def test_latest_keeps_the_highest_version():
    got = NS["latest"]([rec(versionNumber=2, title="v2"), rec(versionNumber=1, title="v1"), rec(versionNumber=3, title="v3"),
                        rec(identifier="2611.00954")])
    assert sorted((r["identifier"], r["title"]) for r in got) == [
        ("2611.00953", "v3"), ("2611.00954", KOMINERS["title"])]


def test_one_bad_record_is_set_aside():
    works = [rec(identifier="2612.00001"), rec(identifier="2612.00002", status="removed"),
             rec(identifier="2612.00003", tools=["Dot"]), rec(identifier="2612.00004")]  # the third: not a ShapeError
    rows, set_aside = NS["shape_rows"](works)
    assert list(rows) == ["hexagon:2612.00001", "hexagon:2612.00004"]
    assert rows["hexagon:2612.00001"]["native_id"] == "hexagon:2612.00001"
    assert set_aside["2612.00002"] == "2612.00002: unknown status 'removed'"
    assert set_aside["2612.00003"].startswith("AttributeError") and len(set_aside) == 2


def test_many_bad_records_or_no_rows_stop():
    works = [rec(identifier=f"2612.{n:05d}", title="" if n < 26 else "A title") for n in range(100)]
    assert len(NS["shape_rows"](works[1:])[1]) == 25
    with pytest.raises(NS["ShapeError"], match="26 records"):
        NS["shape_rows"](works)
    for none_good in ([], works[:1]):
        with pytest.raises(NS["ShapeError"]):
            NS["shape_rows"](none_good)


def _ask(answers):
    """ask(identifier) from {identifier: [answers in turn]}; an exception is raised. Also the list of calls."""
    calls = []

    def ask(ident):
        calls.append(ident)
        answer = answers[ident].pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    return ask, calls


@pytest.mark.parametrize("answers,removed,unclear", [
    ([404], True, None), ([410], True, None), ([200], False, None),
    ([500, 410], True, None), ([OSError("reset"), 200], False, None),
    ([500, 502, 503], False, 503), ([OSError("reset")] * 3, False, "OSError: reset"),
])
def test_confirm_removed(answers, removed, unclear):
    n = len(answers)
    ask, calls = _ask({"2612.10168": list(answers), "2612.00002": [404]})
    got = NS["confirm_removed"](ask, ["hexagon:2612.10168", "hexagon:2612.00002"], pause=0)
    assert got == (["hexagon:2612.10168"] * removed + ["hexagon:2612.00002"],
                   {"hexagon:2612.10168": unclear} if unclear else {})
    assert calls == ["2612.10168"] * n + ["2612.00002"]


def test_many_unclear_removals_stop():
    gone = [f"hexagon:2612.{n:05d}" for n in range(6)]
    assert len(NS["confirm_removed"](lambda i: 503, gone[:5], pause=0)[1]) == 5
    with pytest.raises(NS["ShapeError"], match="outage"):
        NS["confirm_removed"](lambda i: 503, gone, pause=0)


def test_check_pages():
    def ask(url):
        ident = url.rsplit("/", 1)[1]
        if ident == "down":
            raise OSError("reset")
        if ident == "gone":
            return 410, "application/json"
        if ident == "no-pdf" and "/pdf/" in url:
            return 200, "text/html"
        return 200, "application/pdf" if "/pdf/" in url else "text/html; charset=utf-8"

    for papers in (["good"], ["gone", "good", "good"], ["down", "no-pdf", "good"]):
        NS["check_pages"](ask, papers)
    for papers in (["gone", "down", "no-pdf"], []):
        with pytest.raises(NS["ShapeError"], match="did Hexagon move its pages"):
            NS["check_pages"](ask, papers)


@pytest.mark.parametrize("seconds,days", [
    (None, 1), (0, 1), (3600, 1), (86400, 1), (86500, 1), (2 * 86400 - 60, 2), (3 * 86400 + 60, 3),
])
def test_new_cap_grows_with_missed_nights(seconds, days):
    assert NS["new_cap"](2000, seconds) == (2000 * days, days)


def _pages(works, size, total=None, keys=("works", "page")):
    pages = []
    for i in range(0, len(works), size):
        more = i + size < len(works)
        pages.append({keys[0]: works[i:i + size],
                      keys[1]: {"limit": size, "next_cursor": f"c{i + size}" if more else None, "has_more": more,
                                "total": total if total is not None else len(works)}})
    return pages


def test_fetch_all_walks_every_page():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(250)]
    pages = iter(_pages(works, 100))
    seen = []

    def get(url, params):
        seen.append(params.get("cursor"))
        return next(pages)

    got, total = NS["fetch_all"](get, pause=0)
    assert len(got) == 250 and total == 250 and seen == [None, "c100", "c200"]


def test_fetch_all_short_walk_stops():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(150)]
    pages = iter(_pages(works, 100, total=400))
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


def test_fetch_all_paper_published_mid_walk_passes():
    # a paper published after page 1 lands above the cursor: later pages report one more, the walk can't read it
    works = [rec(identifier=f"2611.{n:05d}") for n in range(250)]
    pages = _pages(works, 100)
    for p in pages[1:]:
        p["page"]["total"] = 251
    pages = iter(pages)
    got, total = NS["fetch_all"](lambda u, p: next(pages), pause=0)
    assert len(got) == 250 and total == 250


def test_fetch_all_repeated_cursor_stops():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(300)]
    pages = _pages(works, 100)
    pages[1]["page"]["next_cursor"] = "c100"  # the API hands back the cursor it was given
    pages = iter(pages)
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


def test_fetch_all_more_without_cursor_stops():
    works = [rec(identifier=f"2611.{n:05d}") for n in range(150)]
    pages = _pages(works, 100)
    pages[0]["page"]["next_cursor"] = None
    pages = iter(pages)
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


def test_fetch_all_new_page_shape_stops():
    pages = iter(_pages([rec()], 100, keys=("data", "page")))
    with pytest.raises(NS["ShapeError"]):
        NS["fetch_all"](lambda u, p: next(pages), pause=0)


VAN_STRIEN = ["Sebastian vanStrien van Strien, Sebastian"]  # arXiv's names as repo_works joins them


@pytest.mark.parametrize("hexagon,names,arxiv,arxiv_names,same", [
    ("The rank of 3×3 matrix multiplication over F2 is 23", ["Ana Ruiz"],
     "The rank of 3x3 matrix multiplication over F2 is 23", ["Ruiz, Ana"], True),
    ("A counterexample to Vaught's Conjecture for $L_{\\omega_1,\\omega}$", ["Nathanael L. Ackerman", "Cameron Freer"],
     "A counterexample to Vaught's Conjecture for $L_{ω_1,ω}$", ["Nathanael Ackerman Ackerman, Nathanael L."], True),
    ("Kim's universal octonary form over real quadratic orders", ["Scott Kominers"],
     "Kim's Universal Octonary Form over Real Quadratic Orders", ["Scott Duke Kominers"], True),
    # the two of 5 Dec 2026 that named another paper
    ("Equality of the Jellium and the Uniform Electron Gas Energies", ["Mihaly A. Csirik"],
     "The non-uniform electron gas", ["Mihaly Csirik Csirik, Mihaly A."], False),
    ("Entire, meromorphic and rational Thurston maps: existence and uniqueness of realizations", ["sebastian van strien"],
     "The Thurston algorithm for general entire maps on the complex plane: Existence and uniqueness of realizations",
     VAN_STRIEN, False),
    # same title, no shared author: not proof
    ("Kim's universal octonary form over real quadratic orders", ["Scott Kominers"],
     "Kim's universal octonary form over real quadratic orders", ["Ana Ruiz"], False),
    # a sequel, a note, another Greek letter
    ("Bounds for alpha-stable processes II", ["Ana Ruiz"], "Bounds for alpha-stable processes", ["Ana Ruiz"], False),
    ("A note on bounds for stable processes", ["Ana Ruiz"], "Bounds for stable processes", ["Ana Ruiz"], False),
    ("Bounds for $\\alpha$-stable processes", ["Ana Ruiz"], "Bounds for $\\beta$-stable processes", ["Ana Ruiz"], False),
    ("Bounds for stable processes, Part I", ["Ana Ruiz"], "Bounds for stable processes, Part II", ["Ana Ruiz"], False),
    ("Results of the 2024 census of stable processes", ["Ana Ruiz"], "Results of the 2025 census of stable processes",
     ["Ana Ruiz"], False),
    # TeX against Unicode in exponents and bounds, the same paper (2 of the 37 on 5 Dec 2026)
    ("Decay of correlations in the two-dimensional RP2 model", ["Ana Ruiz"],
     "Decay of correlations in the two-dimensional RP$^2$ model", ["Ana Ruiz"], True),
    ("Erdős's 1974 problem: the ball is the unique maximizer in d ≥ 2", ["Ana Ruiz"],
     "Erdős's 1974 problem: the ball is the unique maximizer in $d\\ge2$", ["Ana Ruiz"], True),
    ("Some title", ["Ana Ruiz"], None, [], False),
])
def test_same_paper(hexagon, names, arxiv, arxiv_names, same):
    assert NS["same_paper"](hexagon, names, arxiv, arxiv_names) is same
