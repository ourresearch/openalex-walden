"""Offline checks for the Illinois Campus Research Board fetcher: python -m unittest -v test_uiuc_research_board_awards."""
import sys
from pathlib import Path as _Path

sys.path.insert(0, str(_Path(__file__).resolve().parents[1] / "lib"))
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import pyarrow.parquet as pq

from award_schemas import UIUC_RESEARCH_BOARD_SCHEMA
import uiuc_research_board_awards as rb


def award(log_id, fy, pi="Adler, Rachel", title="Accessible Software Design", beckman="False", **extra):
    a = {"LogID": log_id, "PI": pi, "FY": str(fy), "Title": title, "AwardedBeckman": beckman, "SubCommittee": "PSE",
         "College": "School of Information Sciences", "Department": "Information Sciences", "Abstract": None,
         "FinalReport": None}
    a.update(extra)
    return a


class Api:
    """Serves FY=All and FY=<year> through the download() seam."""

    def __init__(self, by_year, listed=None):
        self.by_year, self.calls, self.override = by_year, [], {}
        self.listed = listed if listed is not None else [{"FY": str(y)} for y in sorted(by_year)]

    def download(self, session, url, path, **kwargs):
        u = urlparse(url)
        assert f"{u.scheme}://{u.netloc}{u.path}" == rb.API_URL, url
        fy = parse_qs(u.query)["FY"][0]
        self.calls.append(fy)
        body = self.override.get(fy, self.listed if fy == "All" else self.by_year.get(int(fy), []))
        path.write_text(body if isinstance(body, str) else json.dumps(body))


YEARS = {2014: [award("RB14023", 2014, pi="Caetano-Anolles, Gustavo", beckman="True")],
         2015: [award("RB15126", 2015, title="  Two  spaces kept  "), award("RB15004", 2015)],
         2016: []}


class ResearchBoardFetcherTest(unittest.TestCase):
    def setUp(self):
        self.p = [patch.object(rb, "REQUEST_DELAY", 0), patch.object(rb, "MIN_ROWS", 1)]
        for p in self.p:
            p.start()

    def tearDown(self):
        for p in self.p:
            p.stop()

    def build(self, api):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with patch.object(rb, "download", api.download):
            return rb.build(Path(tmp.name)), Path(tmp.name)

    def test_every_field_as_published(self):
        api = Api(YEARS)
        path, tmp = self.build(api)
        table = pq.read_table(path)
        self.assertTrue(table.schema.equals(UIUC_RESEARCH_BOARD_SCHEMA, check_metadata=False))
        self.assertEqual(api.calls, ["All", "2014", "2015", "2016"])   # the newest listed year may be empty
        total = json.loads(pq.read_metadata(path).metadata[b"openalex.funder_total"])
        self.assertEqual(total["value"], 3)
        self.assertEqual(total["fiscal_years"], {"2014": 1, "2015": 2, "2016": 0})
        rows = table.to_pylist()
        self.assertEqual([r["log_id"] for r in rows], ["RB14023", "RB15004", "RB15126"])   # sorted by LogID
        a = rows[0]
        self.assertEqual((a["fiscal_year"], a["pi"], a["awarded_beckman"], a["sub_committee"], a["college"], a["department"]),
                         ("2014", "Caetano-Anolles, Gustavo", "True", "PSE", "School of Information Sciences",
                          "Information Sciences"))
        self.assertEqual((a["abstract"], a["final_report"]), (None, None))
        self.assertEqual(a["source_url"], rb.API_URL + "?FY=2014")
        self.assertEqual(rows[2]["title"], "  Two  spaces kept  ")   # as published; walden trims
        self.assertFalse(list(tmp.iterdir())[1:])   # only the parquet is left

    def test_refusals(self):
        cases = [
            ({"All": [{"FY": "2014"}, {"FY": "2016"}]}, "without a gap"),
            ({"All": [{"FY": "2015"}, {"FY": "2016"}]}, "without a gap"),     # FY2014 no longer listed
            ({"All": "<html>error</html>"}, "Expecting value"),
            ({"All": [{"FY": "2014", "Count": 3}]}, "not a list of"),
            ({"2015": []}, "FY2015: no awards"),                                # a past year comes back empty
            ({"2015": [award("RB15004", 2015, Budget="1000")]}, "fields changed"),
            ({"2015": [award("RB15004", 2014)]}, "says FY 2014"),
            ({"2015": [award("RB1500", 2015)]}, "not RB \\+ 5 digits"),
            ({"2015": [award("RB14023", 2015)]}, "RB14023 repeats"),
            ({"2015": [award("RB15004", 2015, Title=" ")]}, "has no title"),
            ({"2015": [award("RB15004", 2015, PI=None)]}, "has no pi"),
            ({"2015": {"error": "x"}}, "not a list"),
        ]
        for override, message in cases:
            with self.subTest(message=message):
                api = Api(YEARS)
                api.override = override
                with self.assertRaisesRegex(ValueError, message):
                    self.build(api)

    def test_floor(self):
        with patch.object(rb, "MIN_ROWS", 4), self.assertRaisesRegex(ValueError, "3 awards, fewer than 4"):
            self.build(Api(YEARS))

    def test_main_passes_the_jobs_target_and_its_ceiling(self):
        with patch.object(rb, "run") as run:
            rb.main(target="volume")
        run.assert_called_once_with("uiuc_research_board", rb.build, UIUC_RESEARCH_BOARD_SCHEMA, "volume", ids=("log_id",),
                                    max_new=150)

    def test_prefix(self):
        import award_fetch
        self.assertEqual(award_fetch.destination("uiuc_research_board", __import__("datetime").date(2026, 12, 1)),
                         ("openalex-ingest", "awards/uiuc_research_board/2026-12-01.parquet"))


if __name__ == "__main__":
    unittest.main()
