"""The fetchers' publication on Databricks: the checks against the object the Awards job reads (rows, new ids), the Volume
copy, the S3 copy and its check, and publishing a checked file. dbutils.fs and the counts are faked; the staging Volume is a
temporary folder."""
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import award_fetch   # noqa: E402

NOW = datetime(2026, 12, 14, 6, tzinfo=timezone.utc)
PREFIX = "s3://openalex-ingest/awards/nih_reporter/"
SCHEMA = pa.schema([("id", pa.string())])


class FakeFs:
    """dbutils.fs over a dict of uri -> (rows, size, modification time)."""
    def __init__(self, objects=None, missing=False):
        self.objects = dict(objects or {})
        self.missing = missing
        self.copies = []

    def ls(self, path):
        if self.missing:
            raise Exception("java.io.FileNotFoundException: No such file or directory: " + path)
        if path in self.objects:
            rows, size, mtime = self.objects[path]
            return [SimpleNamespace(path=path, name=path.rsplit("/", 1)[1], size=size, modificationTime=mtime)]
        return [SimpleNamespace(path=u, name=u.rsplit("/", 1)[1], size=s, modificationTime=m)
                for u, (r, s, m) in self.objects.items() if u.startswith(path)]

    def cp(self, src, dst):
        self.copies.append((src, dst))
        table = pq.read_table(src)
        self.objects[dst] = (table.num_rows, Path(src).stat().st_size, 2)
        return True

    def rows(self, uri):
        return self.objects[uri][0]


def parquet(tmp_path, n):
    path = tmp_path / "out.parquet"
    pq.write_table(pa.table({"id": [str(i) for i in range(n)]}, schema=SCHEMA), path)
    return path


STAGED = "2026-12-14T060000Z.parquet"   # staged_name(NOW)


def no_new(uri, last, ids):
    return 0


@pytest.fixture(autouse=True)
def staging(tmp_path, monkeypatch):
    monkeypatch.setattr(award_fetch, "STAGING", tmp_path / "volume")
    monkeypatch.setattr(award_fetch, "ACCEPT_NEW_IDS", None)
    return tmp_path / "volume"


def publish(path, rows, fs, target="s3", **kw):
    return award_fetch.publish("nih_reporter", path, rows, path.stat().st_size, NOW, target, fs, fs.rows, **kw)


def test_a_first_load_publishes_and_checks_the_object(tmp_path, staging):
    fs = FakeFs(missing=True)
    path = parquet(tmp_path, 3)
    fs.missing = False   # the prefix is created by the copy
    fs.ls = (lambda real: (lambda p: [] if p == PREFIX else real(p)))(fs.ls)
    uri, previous, new = publish(path, 3, fs)
    assert (uri, previous, new) == (PREFIX + "2026-12-14.parquet", 0, None)
    assert fs.copies == [(str(staging / "nih_reporter" / STAGED), uri)]
    assert fs.objects[uri][:2] == (3, path.stat().st_size)   # the object checked after the copy is the one built
    assert not (staging / "nih_reporter" / STAGED).exists()   # the Volume copy goes once S3 has it


def test_a_new_prefix_counts_as_no_rows(tmp_path):
    assert award_fetch.newest(FakeFs(missing=True), PREFIX) is None


def test_a_listing_error_stops_the_run():
    class Broken(FakeFs):
        def ls(self, path):
            raise Exception("AccessDenied")
    with pytest.raises(Exception, match="AccessDenied"):
        award_fetch.newest(Broken(), PREFIX)


def test_fewer_rows_than_the_newest_object_is_refused(tmp_path, staging):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (10, 100, 5), PREFIX + "2026-11-30.parquet": (2, 50, 9),
                 PREFIX + "notes.txt": (99, 1, 99)})
    path = parquet(tmp_path, 1)
    with pytest.raises(ValueError, match="shrank from 2 to 1"):
        award_fetch.run("nih_reporter", lambda d: parquet(d, 1), SCHEMA, "s3", fs, fs.rows)
    assert fs.copies == [] and not staging.exists()


def test_a_source_that_drops_projects_may_shrink_to_its_share(tmp_path):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (100, 100, 5)})
    assert publish(parquet(tmp_path, 96), 96, fs, keep_share=0.96)[1] == 100
    with pytest.raises(ValueError, match="shrank from 100 to 95"):
        publish(parquet(tmp_path, 95), 95, FakeFs({PREFIX + "2026-12-07.parquet": (100, 100, 5)}), keep_share=0.96)


def test_the_newest_object_is_the_one_the_awards_job_reads():
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (10, 100, 5), PREFIX + "2026-11-30.parquet": (2, 50, 9),
                 PREFIX + "2026-12-01.parquet": (3, 50, 9)})
    assert award_fetch.newest(fs, PREFIX).path == PREFIX + "2026-12-01.parquet"   # modification time, then path


def test_a_parity_run_stops_at_the_volume(tmp_path, staging):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (3, 100, 5)})
    path = parquet(tmp_path, 4)
    uri, previous, new = publish(path, 4, fs, "volume", ids=("id",), max_new=0, count_new=lambda u, l, i: 7)
    assert (uri, previous, new) == (str(staging / "nih_reporter" / STAGED), 3, 7)   # reported, never refused: nothing reads it
    assert fs.copies == [] and Path(uri).exists()


@pytest.mark.parametrize("landed", [(2, None), (3, 1)])   # (rows, size): fewer rows at the right size; the right rows, short
def test_an_object_that_differs_after_the_copy_fails(tmp_path, landed):
    path = parquet(tmp_path, 3)
    class Short(FakeFs):
        def cp(self, src, dst):
            self.objects[dst] = (landed[0], landed[1] or path.stat().st_size, 2)
            return True
    fs = Short()
    fs.ls = (lambda real: (lambda p: [] if p == PREFIX else real(p)))(fs.ls)
    with pytest.raises(ValueError, match="verification failed"):
        publish(path, 3, fs)


def test_a_failed_copy_fails(tmp_path):
    class Refused(FakeFs):
        def cp(self, src, dst):
            return False
    fs = Refused()
    fs.ls = (lambda real: (lambda p: [] if p == PREFIX else real(p)))(fs.ls)
    path = parquet(tmp_path, 3)
    with pytest.raises(ValueError, match="Copy to .* failed"):
        publish(path, 3, fs)


def test_a_dated_object_is_never_replaced(tmp_path):
    fs = FakeFs({PREFIX + "2026-12-14.parquet": (3, 100, 5)})
    path = parquet(tmp_path, 3)
    with pytest.raises(ValueError, match="already exists"):
        publish(path, 3, fs)
    assert fs.copies == []


def test_an_empty_newest_object_stops_the_run(tmp_path):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (0, 100, 5)})
    path = parquet(tmp_path, 3)
    with pytest.raises(ValueError, match="has no rows"):
        publish(path, 3, fs)


def test_more_new_ids_than_the_ceiling_is_refused_unless_a_person_accepts_that_count(tmp_path, monkeypatch):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (3, 100, 5)})
    path = parquet(tmp_path, 9)
    many = lambda uri, last, ids: 6
    with pytest.raises(ValueError, match="6 new id against .*ceiling of 5.*accept_new_ids=6"):
        publish(path, 9, fs, ids=("id",), max_new=5, count_new=many)
    monkeypatch.setattr(award_fetch, "ACCEPT_NEW_IDS", 7)   # another count is no acceptance
    with pytest.raises(ValueError, match="ceiling"):
        publish(path, 9, fs, ids=("id",), max_new=5, count_new=many)
    assert fs.copies == []
    monkeypatch.setattr(award_fetch, "ACCEPT_NEW_IDS", 6)
    uri, previous, new = publish(path, 9, fs, ids=("id",), max_new=5, count_new=many)
    assert (uri, new) == (PREFIX + "2026-12-14.parquet", 6)


def test_under_the_ceiling_publishes_and_a_new_prefix_has_no_count(tmp_path):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (3, 100, 5)})
    path = parquet(tmp_path, 9)
    assert publish(path, 9, fs, ids=("id",), max_new=5, count_new=lambda u, l, i: 5)[2] == 5
    calls = []
    fresh = FakeFs()
    fresh.ls = (lambda real: (lambda p: [] if p == PREFIX else real(p)))(fresh.ls)
    assert publish(parquet(tmp_path, 2), 2, fresh, ids=("id",), max_new=0, count_new=lambda *a: calls.append(a))[2] is None
    assert calls == []


def test_staged_publishes_the_checked_file_without_fetching_again(tmp_path, staging, monkeypatch):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (3, 100, 5)})
    later = datetime(2026, 12, 14, 9, tzinfo=timezone.utc)
    monkeypatch.setattr(award_fetch, "datetime", type("D", (datetime,), {"now": classmethod(lambda c, tz=None: later)}))
    award_fetch.run("nih_reporter", lambda d: parquet(d, 4), SCHEMA, "volume", fs, fs.rows, count_new=no_new)
    checked = next((staging / "nih_reporter").glob("*.parquet"))
    def refetch(d):
        raise AssertionError("staged must not fetch")
    award_fetch.run("nih_reporter", refetch, SCHEMA, "staged", fs, fs.rows, count_new=no_new)
    assert fs.copies == [(str(checked), PREFIX + "2026-12-14.parquet")] and not checked.exists()


def test_staged_refuses_an_old_file_or_one_older_than_the_published_one(tmp_path, staging, monkeypatch):
    fs = FakeFs({PREFIX + "2026-12-07.parquet": (3, 100, 5)})
    (staging / "nih_reporter").mkdir(parents=True)
    pq.write_table(pa.table({"id": ["1", "2", "3", "4"]}, schema=SCHEMA), staging / "nih_reporter" / "2026-12-10T060000Z.parquet")
    with pytest.raises(ValueError, match="over 3 days old"):
        award_fetch.run("nih_reporter", None, SCHEMA, "staged", fs, fs.rows, count_new=no_new)
    published = int(datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp() * 1000)
    fs.objects[PREFIX + "2026-12-13.parquet"] = (3, 100, published)
    monkeypatch.setattr(award_fetch, "STAGED_MAX_AGE", 30 * 86400)
    with pytest.raises(ValueError, match="published after this file was fetched"):
        award_fetch.run("nih_reporter", None, SCHEMA, "staged", fs, fs.rows, count_new=no_new)
    assert fs.copies == []


def test_downloads_ask_for_the_unencoded_body(tmp_path):
    seen = {}
    class Response:
        headers = {"Content-Length": "3"}
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def raise_for_status(self): pass
        def iter_content(self, chunk_size): yield b"abc"
    class Session:
        def get(self, url, **kw):
            seen.update(kw.get("headers") or {})
            return Response()
    award_fetch.download(Session(), "https://example.org/x", tmp_path / "x")
    assert seen.get("Accept-Encoding") == "identity" and (tmp_path / "x").read_bytes() == b"abc"


def test_run_refuses_an_empty_file_or_another_schema(tmp_path):
    fs = FakeFs()
    empty = lambda d: (pq.write_table(pa.table({"id": pa.array([], pa.string())}), d / "e.parquet"), d / "e.parquet")[1]
    with pytest.raises(ValueError, match="Empty output"):
        award_fetch.run("nih_reporter", empty, SCHEMA, "s3", fs, fs.rows)
    other = lambda d: (pq.write_table(pa.table({"x": ["1"]}), d / "o.parquet"), d / "o.parquet")[1]
    with pytest.raises(ValueError, match="changed parquet schema"):
        award_fetch.run("nih_reporter", other, SCHEMA, "s3", fs, fs.rows)
    with pytest.raises(ValueError, match="target"):
        award_fetch.run("nih_reporter", other, SCHEMA, "heroku", fs, fs.rows)
