"""For award-identity-build-3's Sunday commit (it lands after the resolver's copy; on main between the two pushes it fails).

Put in notebooks/awards/nightly_grants/tests/. Every line of the resolver's copy of the tested formats
(notebooks/funders/resolver/award_fits_format.body.sql) must be the grant-number function's shape test for that funder, word for
word (inside its COALESCE when the grant-number side tries a looser form first), so the two copies can't drift apart again
(they did: SNSF's and DOE's cut numbers, oxjob #2485 / #2373, 16 Dec 2026).
"""
import re
from pathlib import Path

NIGHTLY = Path(__file__).resolve().parents[1]
NORM = NIGHTLY / "identity" / "udf_award_norm_key.body.sql"
FITS = NIGHTLY.parents[1] / "funders" / "resolver" / "award_fits_format.body.sql"
LINE = re.compile(r"^\s*WHEN funder_id = (\d+) THEN (.*?)\s*$", re.M)
KNOWN = {   # funder_id: "why, owner, date" for a difference someone has decided to keep
    4320334506: "CIHR: the grant-number function cuts a two-letter-and-digit prefix only before six digits (c40ffc36, 15 Nov 2026, oxjob #2014); the resolver copy (71fb1f10) still cuts any 2-4 letter prefix. kit3-shortcode brings it over after Wed 23 Dec; award-identity-build-3, 19 Dec 2026",
}


def test_every_fits_format_line_is_a_line_of_the_grant_number_function():
    norm = {}
    for f, body in LINE.findall(NORM.read_text()):
        norm.setdefault(int(f), []).append(body)
    differ = [int(f) for f, body in LINE.findall(FITS.read_text())
              if int(f) not in KNOWN and not any(body.strip("()") in n for n in norm.get(int(f), []))]
    assert differ == []
