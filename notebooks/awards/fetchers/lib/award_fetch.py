"""Bounded downloads and publication for the award fetchers, run as Databricks jobs (jobs/award_fetchers.yaml).

Moved from openalex-ingest's award_fetch.py (Heroku one-off dynos) with the fetchers, so a feed's schedule, failure email
and code live in walden beside the Awards job that reads it (atlas gap 6, oxjob #2014, 12 Dec). Downloads are unchanged
except that they ask for an unencoded body, so the size check compares like with like.
Publication: a fetcher builds one parquet on the driver's disk; run() refuses an empty file or a changed schema and copies
it into the staging Volume under a name of its own (serverless copies to S3 only from a Volume, FetchCtgov 18 Nov). Against
the newest object under the source's prefix (the one the Awards job reads) it refuses fewer rows, and counts the ids that
object lacks. Targets:
  volume  stops there and reports: the first run by hand, checked by a person (nothing reads the Volume);
  staged  publishes the file a volume run left, once checked, without fetching again;
  s3      fetches and publishes: the schedule's run, once the job is unpaused.
Publishing refuses more new ids than the source's ceiling (its own history, set in its module) unless a person passes that
exact count as accept_new_ids for one run, and never replaces a dated object: a bad file is held by freezing its
sources.csv row, never by an S3 delete. The S3 object is checked for size and rows after the copy.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
from urllib.parse import urlparse

import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

STAGING = Path("/Volumes/openalex/awards/fetch_staging")
TARGETS = ("volume", "staged", "s3")
ACCEPT_NEW_IDS = None      # one run's exact count of new ids a person checked and accepts (FetchAwards' accept_new_ids)
STAGED_MAX_AGE = 3 * 86400  # a staged file older than this is fetched again, not published


def http_session():
    session = requests.Session()
    retry = Retry(total=4, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET"])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def check_disk(directory):
    if shutil.disk_usage(directory).free < 512 * 1024 ** 2:
        raise OSError("Disk reserve below 512 MiB")


def download(session, url, path, expected_size=None):
    # Retry interrupted bodies from byte zero; never reuse a partial download.
    for attempt in range(3):
        try:
            # identity: Content-Length then measures the bytes written (requests decodes gzip, so the sizes differ)
            with session.get(url, stream=True, timeout=(15, 120), headers={"Accept-Encoding": "identity"}) as response:
                response.raise_for_status()
                size = expected_size or int(response.headers.get("Content-Length", 0))
                if shutil.disk_usage(path.parent).free < size + 1024 ** 3:
                    raise OSError("Less than 1 GiB reserve after this download")
                with path.open("wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        handle.write(chunk)
                        if shutil.disk_usage(path.parent).free < 512 * 1024 ** 2:
                            raise OSError("Disk reserve below 512 MiB")
                if size and path.stat().st_size != size:
                    raise ValueError("Incomplete download (size mismatch)")
            return
        except (requests.RequestException, ValueError):
            path.unlink(missing_ok=True)
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def destination(source, date):
    # The prefix walden's Awards job (CreateOrUpdateAwards.sql) reads; it takes the newest object.
    allowed = f"s3://openalex-ingest/awards/{source}/"
    prefix = os.environ.get(f"{source.upper()}_AWARDS_S3_PREFIX", allowed)
    if prefix != allowed:
        raise ValueError(f"Award fetchers only publish to {allowed}")
    parsed = urlparse(prefix)
    return parsed.netloc, parsed.path.lstrip("/") + f"{date:%Y-%m-%d}.parquet"


def parquet_objects(fs, prefix):
    """The prefix's *.parquet objects; [] for a new prefix. Any other listing error stops the run, so it can never bypass
    the checks below."""
    try:
        listed = fs.ls(prefix)
    except Exception as e:   # dbutils raises a py4j/Spark-Connect error wrapping java.io.FileNotFoundException
        if "FileNotFoundException" in str(e) or "does not exist" in str(e):
            return []
        raise
    return [f for f in listed if f.name.endswith(".parquet")]


def newest(fs, prefix):
    """The object the Awards job would read: the newest *.parquet (modification time, then path). None for a new prefix."""
    return max(parquet_objects(fs, prefix), key=lambda f: (f.modificationTime, f.path), default=None)


def staged_name(now):
    """One staging file per run, so a parity run and a publishing run never share one."""
    return f"{now:%Y-%m-%dT%H%M%SZ}.parquet"


def staged_time(path):
    return datetime.strptime(path.name, "%Y-%m-%dT%H%M%SZ.parquet").replace(tzinfo=timezone.utc)


def checked_file(source, now):
    """target staged: the newest file a volume run left for this source, if it is recent."""
    files = sorted((STAGING / source).glob("*.parquet")) if (STAGING / source).is_dir() else []
    if not files:
        raise ValueError(f"No staged {source} file: run target=volume first and check it")
    if (now - staged_time(files[-1])).total_seconds() > STAGED_MAX_AGE:
        raise ValueError(f"The staged {source} file {files[-1].name} is over {STAGED_MAX_AGE // 86400} days old; fetch again")
    return files[-1]


def spark_new_ids(uri, last, ids):
    """Rows of uri whose ids (null-safe) are in no row of last, counted on Databricks."""
    from databricks.sdk.runtime import spark
    cols = ", ".join(f"`{c}`" for c in ids)
    on = " AND ".join(f"n.`{c}` <=> o.`{c}`" for c in ids)
    return spark.sql(f"SELECT count(*) n FROM (SELECT DISTINCT {cols} FROM parquet.`{uri}`) n "
                     f"LEFT ANTI JOIN (SELECT DISTINCT {cols} FROM parquet.`{last}`) o ON {on}").collect()[0]["n"]


def publish(source, path, rows, size, now, target, fs, count_rows, ids=(), max_new=None, count_new=None, keep_share=1.0):
    """The checks against the newest object, the Volume copy, then (staged, s3) the S3 object, checked."""
    bucket, key = destination(source, now)
    prefix = f"s3://{bucket}/{key.rsplit('/', 1)[0]}/"
    uri = f"s3://{bucket}/{key}"
    objects = parquet_objects(fs, prefix)
    last = max(objects, key=lambda f: (f.modificationTime, f.path), default=None)
    previous = count_rows(last.path) if last else 0
    if last and not previous:
        raise ValueError(f"The newest object {last.path} has no rows; check the prefix before publishing")
    if rows < previous * keep_share:
        raise ValueError(f"Output shrank from {previous} to {rows} (newest object {last.path}); refusing upload")
    if path.parent == STAGING / source:   # target staged: the checked file itself
        staged = path
    else:
        staged = STAGING / source / staged_name(now)
        staged.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, staged)
    if staged.stat().st_size != size or pq.ParquetFile(staged).metadata.num_rows != rows:
        raise ValueError(f"The staged copy {staged} differs from the built file; refusing upload")
    new = count_new(str(staged), last.path, ids) if last and ids else None
    if target == "volume":
        return str(staged), previous, new
    if last and last.modificationTime / 1000 > staged_time(staged).timestamp():
        raise ValueError(f"{last.path} was published after this file was fetched; fetch again")
    if new is not None and max_new is not None and new > max_new and new != ACCEPT_NEW_IDS:
        raise ValueError(f"{new} new {'/'.join(ids)} against {last.path}, above {source}'s ceiling of {max_new}; "
                         f"refusing upload. A person who has checked them reruns with accept_new_ids={new}")
    if any(f.path == uri for f in objects):
        raise ValueError(f"{uri} already exists: a dated file is never replaced (freeze the sources.csv row to hold one)")
    if not fs.cp(str(staged), uri):
        raise ValueError(f"Copy to {uri} failed")
    listed = fs.ls(uri)
    if len(listed) != 1 or listed[0].size != size or count_rows(uri) != rows:
        raise ValueError(f"Uploaded object verification failed: {uri}")
    staged.unlink()
    return uri, previous, new


def run(source, build, schema, target=None, fs=None, count_rows=None, ids=(), max_new=None, count_new=None, keep_share=1.0):
    """ids: the columns that identify one award in the file; max_new: the most new ids one run may publish; keep_share: the
    share of the newest object's rows a file must keep (1.0: never fewer; a source that drops projects matches its
    sources.csv row floor)."""
    global ACCEPT_NEW_IDS
    if target is None:   # a hand run from a terminal; the job passes its target
        parser = argparse.ArgumentParser(description=f"Fetch {source} awards")
        parser.add_argument("--target", choices=TARGETS, default="volume")
        parser.add_argument("--accept-new-ids", type=int)
        args = parser.parse_args()
        target, ACCEPT_NEW_IDS = args.target, args.accept_new_ids
    if target not in TARGETS:
        raise ValueError(f"target must be one of {TARGETS}")
    if fs is None or count_rows is None:
        from databricks.sdk.runtime import dbutils, spark
        fs = fs or dbutils.fs
        count_rows = count_rows or (lambda uri: spark.read.parquet(uri).count())
    count_new = count_new or spark_new_ids
    now = datetime.now(timezone.utc)
    destination(source, now)  # Reject unsafe config before any I/O.
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix=f"awards-{source}-") as workdir:
        if target == "staged":
            path = checked_file(source, now)
            now = staged_time(path)
        else:
            check_disk(workdir)
            path = build(Path(workdir))
            check_disk(workdir)
        parquet = pq.ParquetFile(path)
        rows = parquet.metadata.num_rows
        if not rows or not parquet.schema_arrow.equals(schema, check_metadata=False):
            raise ValueError("Empty output or changed parquet schema; refusing upload")
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        size = path.stat().st_size
        uri, previous, new = publish(source, path, rows, size, now, target, fs, count_rows, ids, max_new, count_new,
                                     keep_share)
        print(json.dumps({"source": source, "target": target, "uri": uri, "rows": rows, "previous_rows": previous,
                          "new_ids": new, "max_new_ids": max_new, "accepted_new_ids": ACCEPT_NEW_IDS,
                          "bytes": size, "runtime_seconds": round(time.monotonic() - started, 3),
                          "sha256": digest.hexdigest()}), flush=True)
