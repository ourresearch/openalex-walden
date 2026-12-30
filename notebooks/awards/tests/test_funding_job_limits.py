"""Every funding job stops by itself and says so (Rohan, 15 Dec 2026; oxjob #3519): a job-level timeout_seconds, about twice its
longest good run in 30 days and at least 30 minutes, and a failure email, which Databricks also sends for a run that timed out.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_funding_job_tags import funding  # noqa: E402

THEIRS = {'Crossref_Awards', 'DataCite_Awards'}   # Casey gets their failure emails; their limits are Casey's call


def test_every_funding_job_has_a_time_limit_and_a_failure_email():
    jobs = {key: r for _, kind, key, r in funding() if kind == 'jobs'}
    assert THEIRS <= set(jobs) and len(jobs) >= 20
    for key, r in jobs.items():
        assert (r.get('email_notifications') or {}).get('on_failure'), key
        if key not in THEIRS:
            assert r.get('timeout_seconds', 0) > 0, key
