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
import funder_twin  # noqa: E402
import nih_fold  # noqa: E402
import registry_twin  # noqa: E402
import title_lead_twin  # noqa: E402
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


# ---------- parts on (award_relations.roll_up, oxjob #2326): the retirement's target is a part of a grant ----------
CENTRE, TARGET_WORK = 300, 3      # TARGET (200) is a part of 300, so tonight its paper links are on 300


def nih(c):
    c.nih = True
    nih_fold.link_conservation(c)


def eu(c):
    c.eu = True
    nih_fold.link_conservation(c)


def doi(c):
    """DOI twins (registry_twin shape 2, every night): tonight's retirement as a doi_twins pair instead of a manifest row."""
    c.counts["doi_twin_pairs"] = 1
    c.db.execute(f"INSERT INTO retirement_sources SELECT old_id, canonical_id, '{registry_twin.DOI_TWIN_SOURCE}' FROM retirements_manifest")
    registry_twin.link_conservation(c)


PART_GATES = GATES + [(nih_fold.NIH_CLASS, nih, "NIH_MAPPED_LINKS_PRESERVED"), (nih_fold.EU_CLASS, eu, "EU_MAPPED_LINKS_PRESERVED"),
                     (funder_twin.FUNDER_TWIN_CLASS, funder_twin.link_conservation, "FUNDER_TWIN_MAPPED_LINKS_PRESERVED"),
                     (title_lead_twin.TITLE_LEAD_TWIN_CLASS, title_lead_twin.link_conservation, "TITLE_LEAD_TWIN_MAPPED_LINKS_PRESERVED"),
                     (registry_twin.DOI_TWIN_SOURCE, doi, "DOI_TWIN_MAPPED_LINKS_PRESERVED")]
APPLIED = {uk_lineage.LINEAGE_TWIN_CLASS: "uk_applied", registry_twin.REGISTRY_TWIN_CLASS: "rt_applied",
           nih_fold.NIH_CLASS: "nih_applied", nih_fold.EU_CLASS: "eu_applied", funder_twin.FUNDER_TWIN_CLASS: "ft_applied",
           title_lead_twin.TITLE_LEAD_TWIN_CLASS: "tl_applied", registry_twin.DOI_TWIN_SOURCE: "dt_applied"}
TARGET_GATE = {uk_lineage.LINEAGE_TWIN_CLASS: "UK_LINEAGE_TARGET_LINKS_PRESERVED", registry_twin.REGISTRY_TWIN_CLASS:
               "REGISTRY_TWIN_TARGET_LINKS_PRESERVED", nih_fold.EU_CLASS: "EU_TARGET_LINKS_PRESERVED",
               funder_twin.FUNDER_TWIN_CLASS: "FUNDER_TWIN_TARGET_LINKS_PRESERVED",
               title_lead_twin.TITLE_LEAD_TWIN_CLASS: "TITLE_LEAD_TWIN_TARGET_LINKS_PRESERVED",
               registry_twin.DOI_TWIN_SOURCE: "DOI_TWIN_TARGET_LINKS_PRESERVED"}
INTO = pytest.mark.parametrize("into", [TARGET, CENTRE], ids=["retires into the part", "retires into its centre"])


def parts_night(evidence_class, tonight_links, into=TARGET):
    """night()'s retirement 100 -> `into`: 200, a part of 300 (relations_roll_up, parts on), or 300 itself. Last night (before
    parts were on) paper 3 linked 200 itself; tonight's producers still name 200 on papers 2 and 3, and the links are served on 300."""
    c = night(evidence_class, ("c1", "ADD", None), tonight_links)
    c.config = {"parts": {"roll_up_sources": ["nih_exporter_components"]}}
    c.db.execute(f"UPDATE retirements_manifest SET canonical_id = {into}")
    c.db.execute(f"INSERT INTO live_work_awards VALUES ({TARGET_WORK}, {{'id': '{G}{TARGET}'}})")
    c.db.execute(f"INSERT INTO work_matches VALUES ({TARGET_WORK}, {TARGET}, 'matcher')")
    table(c.db, "relations_roll_up", "child_id BIGINT, parent_id BIGINT", [(TARGET, CENTRE)])
    return c


ON_CENTRE = [(PERSON_WORK, CENTRE), (COMPUTED_WORK, CENTRE), (TARGET_WORK, CENTRE)]


@INTO
@pytest.mark.parametrize("evidence_class,conserve,gate", PART_GATES)
def test_parts_a_retirement_into_a_part_expects_its_links_on_the_top_level_award(evidence_class, conserve, gate, into):
    """Review F2: the loser's links and the target's own links are on the centre tonight, where work_awards puts a part's
    links; the gates expect them there instead of stopping the night."""
    c = parts_night(evidence_class, ON_CENTRE, into)
    conserve(c)
    assert c.checks[gate] and all(c.checks.values()), c.checks
    assert c.db.execute(f"SELECT loser_id, target_id FROM {APPLIED[evidence_class]}").fetchall() == [(LOSER, CENTRE)]


@pytest.mark.parametrize("evidence_class,conserve,gate", PART_GATES)
def test_parts_a_loser_link_really_lost_from_the_top_level_award_still_stops_the_night(evidence_class, conserve, gate):
    c = parts_night(evidence_class, [(PERSON_WORK, CENTRE), (TARGET_WORK, CENTRE)])          # paper 2's link is gone
    with pytest.raises(RuntimeError, match=gate):
        conserve(c)


@pytest.mark.parametrize("evidence_class,conserve", [(cls, f) for cls, f, _ in PART_GATES if cls in TARGET_GATE])
def test_parts_a_target_link_really_lost_from_the_top_level_award_still_stops_the_night(evidence_class, conserve):
    """Last night's link on the centre itself must stay while a producer still makes it (now through the part)."""
    c = parts_night(evidence_class, [(PERSON_WORK, CENTRE), (COMPUTED_WORK, CENTRE)])
    c.db.execute(f"UPDATE live_work_awards SET award = {{'id': '{G}{CENTRE}'}} WHERE work_id = {TARGET_WORK}")   # on 300 last night
    with pytest.raises(RuntimeError, match=TARGET_GATE[evidence_class]):
        conserve(c)


@INTO
@pytest.mark.parametrize("evidence_class,conserve", [(cls, f) for cls, f, _ in PART_GATES if cls in TARGET_GATE])
def test_parts_last_nights_link_on_a_part_lost_tonight_still_stops_the_night(evidence_class, conserve, into):
    """Re-check residual: on the first night with parts on, last night's link on the part (paper 3 on 200) is the centre's link
    tonight. Lost from the centre while a producer still makes it, it stops the night, as a lost target link does on main."""
    c = parts_night(evidence_class, [(PERSON_WORK, CENTRE), (COMPUTED_WORK, CENTRE)], into)    # paper 3's link is gone
    with pytest.raises(RuntimeError, match=TARGET_GATE[evidence_class]):
        conserve(c)


SIBLING, SIBLING_WORK = 201, 4    # another part of the centre 300


@INTO
@pytest.mark.parametrize("lost", [True, False], ids=["lost tonight", "on the centre tonight"])
@pytest.mark.parametrize("evidence_class,conserve", [(cls, f) for cls, f, _ in PART_GATES if cls in TARGET_GATE])
def test_parts_last_nights_link_on_a_sibling_part_is_guarded_on_the_centre(evidence_class, conserve, into, lost):
    """Review 8 Dec F2: last night paper 4 linked 201, another part of the target's centre 300, and tonight its producer still
    names 201, so the link belongs on 300. The gates read last night's links of every part of the centre (with_parts): lost
    from 300, it stops the night; on 300, the night goes on."""
    tonight = ON_CENTRE + ([] if lost else [(SIBLING_WORK, CENTRE)])
    c = parts_night(evidence_class, tonight, into)
    c.db.execute(f"INSERT INTO relations_roll_up VALUES ({SIBLING}, {CENTRE})")
    c.db.execute(f"INSERT INTO live_work_awards VALUES ({SIBLING_WORK}, {{'id': '{G}{SIBLING}'}})")
    c.db.execute(f"INSERT INTO work_matches VALUES ({SIBLING_WORK}, {SIBLING}, 'matcher')")
    if lost:
        with pytest.raises(RuntimeError, match=TARGET_GATE[evidence_class]):
            conserve(c)
    else:
        conserve(c)
        assert all(c.checks.values()), c.checks
