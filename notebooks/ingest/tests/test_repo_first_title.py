"""oxjob #954 (ZD 29250), #1965: which of a repository record's titles Repo.py keeps. An OJS record's title in its declared
language (title_language.declared_title), else the first usable one (repo_filters.first_title_sql), never the last (its
journal or a translation, oxjob #3361). The rules' own tests are in libraries/dlt_utils/tests."""
from pathlib import Path

INGEST = Path(__file__).resolve().parents[1]
REPO = (INGEST / "Repo.py").read_text()
REPARSE = (INGEST / "RepoReparse.py").read_text()


def test_title_column_reads_both_rules_in_order():
    first = REPO.index('first_title_sql("dc_titles", "`ns0:metadata`.`ns1:dc`.`dc:title`")')
    declared = REPO.index('_title = F.coalesce(declared_title_udf(F.when(_is_ojs, F.col("dc_titles")), F.when(_is_ojs, _language)), _title)')
    assert first < declared < REPO.index('.withColumn("title", F.substring(_title, 0, MAX_TITLE_LENGTH))')
    # no other title column bypasses them
    assert '.withColumn("title", F.substring(F.col("`ns0:metadata`.`ns1:dc`.`dc:title`")' not in REPO


def test_harvest_reads_every_repeated_element_as_text():
    """Read as a struct (for its xml:lang), a title with an inline tag loses the text around it (Project MUSE, 460,793 titles)."""
    read = REPO[REPO.index("_dc_read_struct = StructType(["):REPO.index("repository_schema = StructType([")]
    assert "ArrayType(StringType())" in read and "_VALUE" not in REPO[:REPO.index("def fold_dc_wrapper")]


def test_every_list_the_harvest_keeps_goes_through_a_reparse():
    repeated = REPO[REPO.index("DC_REPEATED = {"):]
    repeated = repeated[:repeated.index("}")]
    lists = REPARSE[REPARSE.index("LIST_COLUMNS = ("):]
    lists = lists[:lists.index(")")]
    kept = [part.split('"')[1] for part in repeated.split(": ")[1:]]
    assert kept == ["dc_sources", "dc_titles", "dc_languages"] and all(f'"{c}"' in lists for c in kept)
    assert REPARSE.count("LIST_COLUMNS") >= 6  # read back, kept, selected, added to the table, compared by the MERGE


def test_a_reparse_takes_every_list_from_its_ids_table():
    """Rows stored before 23 Dec 2026 hold only the last dc:language: without the others 1,373 of 43,513 titles come out wrong."""
    only = REPARSE[REPARSE.index("def _only_native_ids(df):"):REPARSE.index("def _keep_supplied_lists(df):")]
    assert "for c in LIST_COLUMNS if c in ids.columns" in only and "ignorenulls=True" in only
    assert 'F.coalesce(c, f"_supplied_{c}")' in only  # a list the stored row has wins
    assert '("repository_id", "datestamp") if c in ids.columns' in only  # lists read from one version stay on it
