"""identity/tested_formats.sql is what gen_award_norm_key.py writes from the extraction rules (oxjob #2176): no one edits it by hand."""
import pathlib

import gen_award_norm_key as gen

FILE = pathlib.Path(__file__).resolve().parents[1] / "notebooks/awards/nightly_grants/identity/tested_formats.sql"


def test_file_is_the_generators():
    assert FILE.read_text(encoding="utf-8") == gen.tested_formats_body()
