"""A person's grant add on the night its grant retires (oxjob #2652).

The strict link-conservation gates, UK_LINEAGE_MAPPED_LINKS_PRESERVED (uk_lineage) and REGISTRY_TWIN_MAPPED_LINKS_PRESERVED
(registry_twin), require every link a retiring grant had last night to reach its target tonight, unless a SUPPRESS row explains
the removal. A link only a person's add made must pass them when the add still applies, when it was undone (users-api writes a
newer remove row: a SUPPRESS row), when its row went with a deleted account, and when its work is no longer served. A computed
link that is really lost must still stop the night. The real gate SQL runs on DuckDB."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import registry_twin  # noqa: E402
import uk_lineage  # noqa: E402

duckdb = pytest.importorskip("duckdb")
G = "https://openalex.org/G"
LOSER, TARGET = 100, 200
PERSON_WORK, COMPUTED_WORK = 1, 2


class Row(dict):
    __getattr__ = dict.__getitem__


class DuckC:
    """A Nightly stand-in on DuckDB: artifacts are tables named after the artifact; outputs name last night's tables."""
    def __init__(self, db):
        self.db, self.r, self.counts, self.checks, self.config = db, "", {}, {}, {}
        self.outputs = {"work_awards": "live_work_awards", "list_audit": "live_list_audit"}

    @staticmethod
    def t(q):   # Spark to DuckDB: join words, and count_if (NULL over no rows on DuckDB, 0 on Spark)
        q = re.sub(r"count_if\(([^()]*)\)", r"count(CASE WHEN \1 THEN 1 END)", q)
        return q.replace("LEFT ANTI JOIN", "ANTI JOIN").replace("LEFT SEMI JOIN", "SEMI JOIN").replace(":rid", "'r1'")

    def sql(self, q, params=None):
        try:
            cur = self.db.execute(self.t(q))
        except duckdb.CatalogException as exc:            # Spark's wording for a missing table
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] " + str(exc)) from exc
        cols = [d[0] for d in cur.description]
        rows = [Row(zip(cols, r)) for r in cur.fetchall()]
        return type("Result", (), {"collect": lambda self: rows})()

    def artifact(self, name, q, params=None):
        self.sql(f"CREATE OR REPLACE TABLE {name} AS {q}")
        return name

    def zero(self, name, q):
        rows = self.sql(f"SELECT * FROM ({q}) x LIMIT 20").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + ": " + repr(rows))

    def count(self, name, relation):
        self.counts[name] = n = self.sql(f"SELECT count(*) n FROM {relation} x").collect()[0].n
        return n

    def has_extra(self, name):
        return name == "migration_manifest"


def table(db, name, cols, rows=()):
    db.execute(f"CREATE OR REPLACE TABLE {name} ({cols})")
    for r in rows:
        db.execute(f"INSERT INTO {name} VALUES ({','.join('?' * len(r))})", r)


def night(evidence_class, curation, tonight_links, suppress=(), audit=True):
    """Last night: grant 100 on paper 1 (only a person's add, curation c1) and on paper 2 (computed). Tonight 100 retires into
    200 through the migration manifest; `curation` = c1's row tonight (None: gone), `tonight_links` = tonight's candidate links."""
    db = duckdb.connect()
    table(db, "migration_manifest_v", "evidence_class VARCHAR", [(evidence_class,)])
    table(db, "retirements_manifest", "old_id BIGINT, canonical_id BIGINT, evidence_class VARCHAR", [(LOSER, TARGET, evidence_class)])
    table(db, "retirement_sources", "old_id BIGINT, canonical_id BIGINT, source VARCHAR")
    table(db, "live_work_awards", "work_id BIGINT, award STRUCT(id VARCHAR)",
          [(PERSON_WORK, {"id": G + str(LOSER)}), (COMPUTED_WORK, {"id": G + str(LOSER)})])
    table(db, "live_list_audit", "list_name VARCHAR, action VARCHAR, status VARCHAR, source VARCHAR, served_work_id BIGINT, "
          "award_stable_id BIGINT", [("curations", "ADD", "ADDED", "c1", PERSON_WORK, LOSER)] if audit else [])
    table(db, "work_survivors", "loser_work_id BIGINT, survivor_work_id BIGINT")
    table(db, "work_awards_candidate", "work_id BIGINT, award STRUCT(id VARCHAR)", [(w, {"id": G + str(a)}) for w, a in tonight_links])
    table(db, "curations_keyed", "curation_id VARCHAR, action VARCHAR, not_applied VARCHAR", [curation] if curation else [])
    table(db, "list_suppress_keyed", "list_name VARCHAR, work_id BIGINT, award_id BIGINT, reason VARCHAR, served_work_id BIGINT, "
          "award_url VARCHAR", [("curations", w, a, None, w, G + str(a)) for w, a in suppress])
    table(db, "list_adds", "work_id BIGINT, stable_id BIGINT, served_work_id BIGINT")
    table(db, "work_matches", "work_id BIGINT, stable_id BIGINT, source VARCHAR", [(COMPUTED_WORK, TARGET, "matcher")])
    table(db, "work_links_moved", "work_id BIGINT, stable_id BIGINT, original_work_id BIGINT",
          [(w, a, w) for w, a in tonight_links])
    table(db, "gtr_v", "id BIGINT, work_id BIGINT")
    table(db, "keys_candidate", "key_type VARCHAR, namespace VARCHAR, source_record_id VARCHAR, stable_id BIGINT")
    table(db, "resolve_candidate", "owner_id BIGINT, stable_id BIGINT, status VARCHAR")
    return DuckC(db)


GATES = [(uk_lineage.LINEAGE_TWIN_CLASS, uk_lineage.link_conservation, "UK_LINEAGE_MAPPED_LINKS_PRESERVED"),
         (registry_twin.REGISTRY_TWIN_CLASS, registry_twin.link_conservation, "REGISTRY_TWIN_MAPPED_LINKS_PRESERVED")]
BOTH = [(PERSON_WORK, TARGET), (COMPUTED_WORK, TARGET)]


@pytest.mark.parametrize("evidence_class,conserve,gate", GATES)
def test_a_persons_add_that_still_applies_moves_to_the_target(evidence_class, conserve, gate):
    c = night(evidence_class, ("c1", "ADD", None), BOTH)
    conserve(c)
    assert c.checks[gate]


@pytest.mark.parametrize("evidence_class,conserve,gate", GATES)
def test_an_undo_is_a_newer_remove_row_so_the_gate_reads_it_as_explained(evidence_class, conserve, gate):
    c = night(evidence_class, ("c1", "ADD", "SUPERSEDED"), [(COMPUTED_WORK, TARGET)], suppress=[(PERSON_WORK, TARGET)])
    conserve(c)
    assert c.checks[gate]


@pytest.mark.parametrize("evidence_class,conserve,gate", GATES)
@pytest.mark.parametrize("curation", [None, ("c1", "ADD", "NO_WORK")], ids=["row gone with its account", "work not served"])
def test_a_persons_add_that_no_longer_applies_is_an_explained_removal(evidence_class, conserve, gate, curation):
    c = night(evidence_class, curation, [(COMPUTED_WORK, TARGET)])
    conserve(c)
    assert c.checks[gate]


@pytest.mark.parametrize("evidence_class,conserve,gate", GATES)
def test_a_computed_link_that_is_really_lost_still_stops_the_night(evidence_class, conserve, gate):
    c = night(evidence_class, ("c1", "ADD", None), [(PERSON_WORK, TARGET)])
    with pytest.raises(RuntimeError, match=gate):
        conserve(c)


@pytest.mark.parametrize("evidence_class,conserve,gate", GATES)
def test_without_last_nights_audit_the_gate_is_as_strict_as_before(evidence_class, conserve, gate):
    c = night(evidence_class, None, [(COMPUTED_WORK, TARGET)], audit=False)
    with pytest.raises(RuntimeError, match=gate):
        conserve(c)
