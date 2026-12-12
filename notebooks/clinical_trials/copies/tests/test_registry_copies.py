"""Registry copies (oxjob #3317): the Elasticsearch publish against a fake client, the notebook's own guards, and that the
copy pattern is the same one in every place that uses it. The SQL is dry-run on dev tables (the job's work/dryrun)."""
import json
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, HERE)
import registry_copies as rc  # noqa: E402

W1, D1, R1, R2 = "https://openalex.org/W1", "https://doi.org/10.1186/isrctn50189673", "https://openalex.org/R1", "https://openalex.org/R2"


class FakeES:
    """One index, with the two helpers publish() uses."""
    def __init__(self, docs=None, lose=0):
        self.docs, self.lose, self.ops = docs, lose, []
        self.indices = self

    def exists(self, index):
        return self.docs is not None

    def create(self, index, mappings, settings):
        assert mappings["properties"]["id"]["type"] == "keyword"
        self.docs = {}

    def refresh(self, index):
        pass

    def count(self, index):
        return {"count": len(self.docs) - self.lose}

    def scan(self, client, index, size, query):
        assert query["_source"] == ["clinical_trial_id"]
        return [{"_id": k, "_source": {"clinical_trial_id": v}} for k, v in self.docs.items()]

    def streaming_bulk(self, client, actions, **kw):
        for a in actions:
            self.ops.append((a["_op_type"], a["_id"]))
            if a["_op_type"] == "delete":
                self.docs.pop(a["_id"])
            else:
                self.docs[a["_id"]] = a["_source"]["clinical_trial_id"]
            yield True, {a["_op_type"]: {"status": 200}}


def test_nothing_retired_makes_no_index():
    es = FakeES()
    assert rc.publish(es, es, {}) == {"index_docs": 0} and es.docs is None


def test_publish_sends_only_what_changed():
    es = FakeES()
    rc.publish(es, es, {W1: R1, D1: R1})
    es.ops.clear()
    assert rc.publish(es, es, {W1: R2, D1: R1}) == {"index_docs": 2, "sent": 1, "dropped": 0}
    assert es.ops == [("index", W1)] and es.docs == {W1: R2, D1: R1}


def test_publish_refuses_a_mass_delete_before_writing():
    es = FakeES({W1: R1, D1: R1})
    with pytest.raises(rc.CopiesError, match="ANSWERS_DELETE_FUSE"):
        rc.publish(es, es, {}, max_delete=1)
    assert es.ops == [] and len(es.docs) == 2
    assert rc.publish(es, es, {}, max_delete=10**9)["dropped"] == 2   # a batch revert


def test_publish_checks_the_count():
    es = FakeES({}, lose=1)
    with pytest.raises(rc.CopiesError, match="INDEX_COUNT"):
        rc.publish(es, es, {W1: R1})


@pytest.mark.parametrize("doi,ok", [
    ("10.1186/isrctn50189673", True), ("10.31525/ct1-nct04381936", True), ("10.1186/isrctn_crossmark_policy", False),
    ("10.31525/cmr-1033e2a", False), ("10.1186/s13063-024-08039-3", False), ("10.1186/isrctn501896730", False)])
def test_copy_pattern(doi, ok):
    assert bool(re.search(rc.COPY_DOI, doi)) is ok


def test_one_pattern_everywhere():
    sys.path.insert(0, os.path.join(HERE, "..", "links", "lib"))
    from trial_work_links import COPY_DOI_PREFIXES      # a family added there must be retired here too
    assert {p.replace("[.]", ".").split("[")[0] for p in rc.COPY_DOI.replace("^", "").split("|")} == set(COPY_DOI_PREFIXES.values())
    nb = json.load(open(os.path.join(ROOT, "notebooks/end2end/CreateSuperLocations.ipynb")))
    src = "".join("".join(c["source"]) for c in nb["cells"])
    assert src.count("registry_copy_tombstones where active) rct on rct.doi = c.native_id") == 1     # the tombstones alone decide


def test_dev_run_must_name_its_own_tables():
    dev = {k: "dev." + k for k in ("out", "pins", "id_map", "ledger", "denylist")}
    rc.check_dev({}, rc.INDEX)
    rc.check_dev(dev, "dev-index")
    with pytest.raises(ValueError):
        rc.check_dev(dev, rc.INDEX)
    for k in dev:
        with pytest.raises(ValueError):
            rc.check_dev({x: v for x, v in dev.items() if x != k}, "dev-index")


def test_the_works_leave_only_after_their_answers_are_live():
    nb = open(os.path.join(HERE, "RegistryCopies.py")).read()
    steps = [nb.index(x) for x in ("c.read_release()", "c.prepare(batch_id, fuse)", "c.resolve(planned=mode == \"retire\")",
                                   "rc.publish(client", "c.commit()")]
    assert steps == sorted(steps) and nb.count("c.commit()") == 1
    assert nb.index("c.check_tables()") < steps[0]
