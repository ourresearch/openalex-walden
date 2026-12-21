"""oxjob #954 (ZD 29250), #1965: Repo.py's title comes from repo_filters.first_title_sql when the stream carries dc_titles,
so every repository's records keep their own (first) title rather than their journal's or a translation (the last
dc:title, oxjob #3361)."""
from pathlib import Path

REPO = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def test_title_column_reads_the_first_title_rule():
    assert 'first_title_sql("dc_titles", "`ns0:metadata`.`ns1:dc`.`dc:title`")' in REPO
    assert '.withColumn("title", F.substring(_title, 0, MAX_TITLE_LENGTH))' in REPO
    # no other title column bypasses it
    assert '.withColumn("title", F.substring(F.col("`ns0:metadata`.`ns1:dc`.`dc:title`")' not in REPO
