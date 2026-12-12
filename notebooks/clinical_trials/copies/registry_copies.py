"""Registry copies: a work that is only a copy of a clinical trial's registry record leaves works, and its trial takes
its place (oxjob #3317; contract SCHEMA § 1). Two families, both Crossref records: ISRCTN's own DOIs (10.1186/isrctn...)
and Case Medical Research's copies of ClinicalTrials.gov records (10.31525/ct1-nct...).

Tables, all `{out}registry_copy_*`:
- `crosswalk`   every copy DOI Crossref has -> the registration it copies. Insert-only. Gold (#3257) reads it too.
- `plan`        what tonight's run decided for each copy not retired yet; replaced every run.
- `tombstones`  the copies kept out of works: append-only, one row per DOI, `active` flipped only by a batch revert.
                `notebooks/end2end/CreateSuperLocations` drops exactly the active rows' Crossref records, so a failure on
                the trials side can never bring a copy back under a new W ID.
- `resolution`  each retired W ID, each ID merged into it, and each copy DOI -> the trial that holds the registration
                now; rebuilt every run, its `served` rows published to Elasticsearch for the API's 404 answers.
- `backup_*`    the identity rows of each batch's works, taken before its tombstones (the revert).
- `candidates`, `resolution_next`  scratch: the copies `plan` is deciding on; tonight's answers until they are published.

A copy is retired only once its registration belongs to a trial of the last release (`trial_release`), every input read at
the version that release names. A new copy whose trial isn't released yet is held out of works the same way, so no W ID is
minted only to be deleted. The tombstones are written last, after the answers are live: a run that fails before that changes
nothing in works.
"""
import json

COPY_DOI = "^10[.]1186/isrctn[0-9]{8}$|^10[.]31525/ct1-nct[0-9]{8}$"
# trial_lookup kinds that name one trial: 'cited' is only a claim by another trial, never an identity
KINDS = "('registration', 'grouped', 'alias')"
RETIRED = ("retire_work", "remove_record_keep_work", "no_work")     # plan: has a released trial, leaves or stays out
INDEX = "clinical-trials-registry-copies"
# endpoint of the location_denylist rows for records that are another deposit of the same registration (a university
# repository's); listed by hand before a batch, taken off by its revert
MIRRORS = "oxjob3317_registry_mirror"
# identity rows the nightly purge (TrackDeletedWorks) deletes for a work that left: table -> (its work column, how a backed-up
# row finds itself). merged_work_ids is never purged.
BACKUPS = {
    "pins": ("work_id", "t.provenance = s.provenance AND t.native_id_namespace <=> s.native_id_namespace AND t.native_id = s.native_id"),
    "id_map": ("id", "t.id = s.id AND t.doi <=> s.doi AND t.pmid <=> s.pmid AND t.arxiv <=> s.arxiv AND t.title_author <=> s.title_author"),
}
MAPPING = {"dynamic": "strict", "properties": {"id": {"type": "keyword"}, "clinical_trial_id": {"type": "keyword"}}}

TABLES = {
    "crossref": "openalex.crossref.crossref_deduplicated",
    "pins": "openalex.works.location_work_ids",
    "mapped": "openalex.works.locations_mapped",
    "denylist": "openalex.works.location_denylist",
    "id_map": "openalex.works.work_id_map",
    "merged_map": "openalex.works.merged_work_ids_map",
    "ledger": "openalex.works.deleted_works",
    "works": "openalex.works.openalex_works",
    "lookup": "openalex.clinical_trials.trial_lookup",
    "aliases": "openalex.clinical_trials.trial_id_aliases",
    "release": "openalex.clinical_trials.trial_release",
    "builds": "openalex.clinical_trials.trial_build_runs",
    "trials": "openalex.clinical_trials.clinical_trials_api_release",
    "out": "openalex.clinical_trials.",
}


class CopiesError(RuntimeError):
    pass


def require(ok, code):
    if not ok:
        raise CopiesError(code)


class Copies:
    def __init__(self, spark, tables=None):
        self.spark = spark
        self.t = {**TABLES, **(tables or {})}
        self.o = self.t["out"] + "registry_copy_"
        self.counts = {}

    def sql(self, q):
        return self.spark.sql(q)

    def one(self, q):
        rows = self.sql(q).collect()
        return rows[0] if rows else None

    def count(self, source):
        return int(self.one(f"SELECT count(*) AS n FROM {source}").n)

    def ddl(self):
        o, t = self.o, self.t
        self.sql(f"""CREATE TABLE IF NOT EXISTS {o}crosswalk (doi STRING, registry STRING, registration_number STRING,
          crossref_type STRING, created_at TIMESTAMP)""")
        self.sql(f"""CREATE TABLE IF NOT EXISTS {o}tombstones (batch_id STRING NOT NULL, doi STRING NOT NULL,
            registry STRING NOT NULL, registration_number STRING NOT NULL, work_id BIGINT, merged_work_ids ARRAY<BIGINT>,
            disposition STRING NOT NULL, trial_id BIGINT, release_id STRING, retired_at TIMESTAMP NOT NULL,
            active BOOLEAN NOT NULL, restored_at TIMESTAMP)
          COMMENT 'oxjob #3317: registry-copy DOIs whose Crossref record left works. Append-only; active is flipped only by a batch revert (copies/RegistryCopies, mode=revert); restored_at says when a reverted copy was back in a live work. Read by CreateSuperLocations, TypeTrialWorkLinks and CreateWunpaywall: never drop or empty it while they read it.'""")
        self.sql(f"""CREATE TABLE IF NOT EXISTS {o}resolution (id STRING, kind STRING, trial_id BIGINT, unresolved BOOLEAN,
          served BOOLEAN, doi STRING, registry STRING, registration_number STRING, retired_at TIMESTAMP)""")
        for name in BACKUPS:
            self.sql(f"CREATE TABLE IF NOT EXISTS {o}backup_{name} AS SELECT '' AS batch_id, * FROM {t[name]} WHERE false")

    def check_tables(self):
        """A lost table must stop the run: recreated empty, it would let every retired copy back in or revert to nothing."""
        for name in ("crosswalk", "tombstones", "resolution", *(f"backup_{b}" for b in BACKUPS)):
            try:
                self.sql(f"DESCRIBE TABLE {self.o}{name}").collect()
            except Exception as e:
                raise CopiesError(f"TABLE_MISSING: {self.o}{name}; restore it (UNDROP TABLE, or Delta time travel), never recreate it") from e

    # -- classify --------------------------------------------------------------------------------------------------
    def classify(self, fuse=2000):
        """Add the copy DOIs Crossref has and the crosswalk doesn't. Never removes or changes a row."""
        o = self.o
        new = f"""SELECT c.native_id AS doi, CASE WHEN c.native_id LIKE '10.1186/%' THEN 'isrctn' ELSE 'nct' END AS registry,
            upper(regexp_extract(c.native_id, '(isrctn|nct)[0-9]+$', 0)) AS registration_number, any_value(c.type) AS crossref_type
          FROM {self.t['crossref']} c LEFT ANTI JOIN {o}crosswalk x ON x.doi = c.native_id
          WHERE (c.native_id LIKE '10.1186/isrctn%' OR c.native_id LIKE '10.31525/ct1-nct%') AND c.native_id RLIKE '{COPY_DOI}'
          GROUP BY c.native_id"""
        n, have = self.count(f"({new})"), self.count(f"{o}crosswalk")
        require(not have or n <= fuse, f"CLASSIFY_FUSE: {n} new copy DOIs in one night (limit {fuse}); none added")
        if n:
            self.sql(f"""INSERT INTO {o}crosswalk (doi, registry, registration_number, crossref_type, created_at)
              SELECT doi, registry, registration_number, crossref_type, current_timestamp() FROM ({new})""")
        self.counts.update(classified=n, crosswalk=have + n)

    # -- the release everything is read from -------------------------------------------------------------------------
    def read_release(self, max_age_hours=30):
        """The last trials release and the versions it names. Raises, before anything is written, when there is none, it is
        old, or its lookup doesn't cover its trials: then nothing retires, nothing comes back, yesterday's answers stand."""
        t = self.t
        r = self.one(f"""SELECT release_id, gold_run_id, api_release_version, get_json_object(counts, '$.lookup_version') AS lookup_version,
            (unix_timestamp(current_timestamp()) - unix_timestamp(created_at)) / 3600 AS age_h
          FROM {t['release']} ORDER BY created_at DESC LIMIT 1""")
        require(r is not None, "NO_TRIALS_RELEASE: nothing to resolve copies against")
        require(float(r.age_h) <= max_age_hours, f"TRIALS_RELEASE_STALE: {r.release_id} is {float(r.age_h):.0f} h old (limit {max_age_hours})")
        b = self.one(f"SELECT aliases_table_version AS v FROM {t['builds']} WHERE run_id = '{r.gold_run_id}' AND status = 'SUCCEEDED'")
        require(r.lookup_version is not None and b is not None and b.v is not None,
                f"RELEASE_VERSIONS_MISSING: {r.release_id} names no lookup or alias version")
        self.release_id = r.release_id
        self.aliases = f"{t['aliases']} VERSION AS OF {int(b.v)}"
        trials = self.trials = f"{t['trials']} VERSION AS OF {int(r.api_release_version)}"
        # (registry, number) -> the released trial that holds the registration
        self.held = f"""(SELECT l.registry, l.number, l.trial_id FROM {t['lookup']} VERSION AS OF {int(r.lookup_version)} l
          LEFT SEMI JOIN {trials} a ON a.id = l.trial_id
          WHERE l.kind IN {KINDS} AND l.status = 'ACTIVE')"""
        n = self.one(f"""SELECT (SELECT count(*) FROM {trials}) AS trials, count(DISTINCT trial_id) AS held, count(*) AS numbers,
          count(DISTINCT registry, number) AS unique_numbers FROM {self.held}""")
        # 99%, not all: one trial with no number must not stop the night, a half-written lookup must
        require(int(n.trials) > 0 and int(n.held) >= 0.99 * int(n.trials),
                f"LOOKUP_INCOMPLETE: release {r.release_id} has {n.trials} trials, its lookup names {n.held}")
        require(int(n.numbers) == int(n.unique_numbers), f"LOOKUP_NOT_UNIQUE: {int(n.numbers) - int(n.unique_numbers)} "
                f"registrations of release {r.release_id} belong to two trials")
        self.counts.update(release_id=self.release_id, trials=int(n.trials))

    # -- retire ------------------------------------------------------------------------------------------------------
    def plan(self):
        """One row per copy with no tombstone yet, or only held (a reverted batch's copies keep theirs, so they are never
        re-retired here):
        retire_work              its work holds nothing else: the work leaves
        remove_record_keep_work  its work holds other records (a paper merged with it): only the copy's record leaves
        no_work                  it never became a work: its DOI starts to answer with the trial
        hold                     never a work and its trial isn't released: kept out of works until it is
        stay                     a work whose registration is in no released trial (expanded access, vanished numbers)
        shared                   its work holds a second copy DOI, so one W ID would mean two trials, or its pin names an ID
                                 that was merged away: left for a person"""
        o, t = self.o, self.t
        cand = f"{o}candidates"     # a table, so the pins are read once
        self.sql(f"""CREATE OR REPLACE TABLE {cand} AS
          SELECT c.* FROM (
            SELECT c.doi, c.registry, c.registration_number, h.trial_id, p.work_id, g.id IS NOT NULL AS merged_away,
              CASE WHEN p.work_id IS NOT NULL THEN count(*) OVER (PARTITION BY p.work_id) ELSE 1 END AS copies_in_work
            FROM {o}crosswalk c
            LEFT JOIN {self.held} h ON h.registry = c.registry AND h.number = c.registration_number
            LEFT JOIN {t['pins']} p ON p.provenance = 'crossref' AND p.native_id_namespace = 'doi' AND p.native_id = c.doi
            LEFT JOIN (SELECT DISTINCT id FROM {t['merged_map']}) g ON g.id = p.work_id) c
          LEFT ANTI JOIN {o}tombstones x ON x.doi = c.doi AND NOT (x.active AND x.disposition = 'hold')""")
        self.sql(f"""CREATE OR REPLACE TABLE {o}plan AS
          WITH leaving AS (SELECT doi FROM {cand} WHERE trial_id IS NOT NULL
                        UNION SELECT doi FROM {o}tombstones WHERE active),
          -- records the work keeps: not a leaving copy, not on the location denylist (a repository's own deposit of the
          -- same registration is listed there before its batch runs, so it doesn't keep the work alive)
          kept AS (
            SELECT m.work_id, count(*) AS n FROM {t['mapped']} m
            LEFT SEMI JOIN {cand} k ON k.work_id = m.work_id AND k.trial_id IS NOT NULL
            LEFT ANTI JOIN leaving l ON m.provenance = 'crossref' AND m.native_id = l.doi
            LEFT ANTI JOIN {t['denylist']} d ON d.provenance = m.provenance AND d.native_id_namespace <=> m.native_id_namespace
              AND d.native_id = m.native_id
            GROUP BY m.work_id),
          merged AS (
            SELECT m.merge_into_id AS work_id, array_sort(collect_set(m.id)) AS ids FROM {t['merged_map']} m
            LEFT SEMI JOIN {cand} k ON k.work_id = m.merge_into_id GROUP BY 1)
          SELECT c.*, coalesce(k.n, 0) AS kept_records, g.ids AS merged_work_ids,
            CASE WHEN c.copies_in_work > 1 OR c.merged_away THEN 'shared'
                 WHEN c.trial_id IS NULL AND c.work_id IS NULL THEN 'hold' WHEN c.trial_id IS NULL THEN 'stay'
                 WHEN c.work_id IS NULL THEN 'no_work' WHEN k.n > 0 THEN 'remove_record_keep_work'
                 ELSE 'retire_work' END AS disposition
          FROM {cand} c LEFT JOIN kept k ON k.work_id = c.work_id LEFT JOIN merged g ON g.work_id = c.work_id""")
        n = {r.disposition: int(r.n) for r in
             self.sql(f"SELECT disposition, count(*) AS n FROM {o}plan GROUP BY 1").collect()}
        dup = self.count(f"(SELECT doi FROM {o}plan GROUP BY doi HAVING count(*) > 1)")
        require(dup == 0, f"PLAN_NOT_UNIQUE: {dup} copy DOIs planned twice")
        self.counts["plan"] = n
        return sum(v for k, v in n.items() if k in RETIRED)

    def prepare(self, batch_id, fuse=2000):
        """Plan one batch and back up its works' identity. Changes nothing anyone reads; `commit` is what retires."""
        o, t = self.o, self.t
        require(batch_id and "'" not in batch_id, "BATCH_ID_MISSING")
        n = self.plan()
        require(n <= fuse, f"RETIRE_FUSE: {n} copies would leave works tonight (limit {fuse}); none did. A planned batch runs "
                           "this notebook by hand with fuse_max set to its size x1.2")
        for name, (key, _) in BACKUPS.items():
            # first drop what a try that never committed left behind
            self.sql(f"""DELETE FROM {o}backup_{name} WHERE batch_id = '{batch_id}' AND {key} NOT IN
              (SELECT work_id FROM {o}tombstones WHERE batch_id = '{batch_id}' AND work_id IS NOT NULL)""")
            self.sql(f"""INSERT INTO {o}backup_{name} SELECT '{batch_id}' AS batch_id, s.* FROM {t[name]} s
              LEFT SEMI JOIN (SELECT work_id FROM {o}plan WHERE disposition IN {RETIRED}) g ON g.work_id = s.{key}""")
        self.check_backup(batch_id, f"{o}plan WHERE disposition IN {RETIRED}")
        self.batch_id, self.planned = batch_id, n
        return n

    def check_backup(self, batch_id, rows):
        """Each copy that had a work has its own pin, with that work's ID, in the backup: what brings it back as the same work."""
        missing = self.count(f"""(SELECT doi, work_id FROM {rows} AND work_id IS NOT NULL) x LEFT ANTI JOIN
          (SELECT native_id, work_id FROM {self.o}backup_pins WHERE batch_id = '{batch_id}' AND provenance = 'crossref') b
          ON b.native_id = x.doi AND b.work_id = x.work_id""")
        require(missing == 0, f"BACKUP_INCOMPLETE: {missing} copies of {batch_id} have no pin with their work's ID in the backup")

    def commit(self):
        """The one write that retires: the next End 2 End leaves these copies out. Run after their answers are published."""
        self.sql(f"""MERGE INTO {self.o}tombstones t
          USING (SELECT * FROM {self.o}plan WHERE disposition IN {RETIRED + ('hold',)}) s ON t.doi = s.doi
          WHEN MATCHED AND t.active AND t.disposition = 'hold' AND s.disposition <> 'hold' THEN UPDATE SET
            batch_id = '{self.batch_id}', work_id = s.work_id, disposition = s.disposition, trial_id = s.trial_id,
            merged_work_ids = CASE WHEN s.disposition = 'retire_work' THEN s.merged_work_ids END,
            release_id = '{self.release_id}', retired_at = current_timestamp()
          WHEN NOT MATCHED THEN INSERT (batch_id, doi, registry, registration_number, work_id, merged_work_ids, disposition,
            trial_id, release_id, retired_at, active)
          VALUES ('{self.batch_id}', s.doi, s.registry, s.registration_number, s.work_id,
            CASE WHEN s.disposition = 'retire_work' THEN s.merged_work_ids END, s.disposition, s.trial_id,
            '{self.release_id}', current_timestamp(), true)""")
        self.counts.update(batch_id=self.batch_id, retired=self.planned)

    # -- revert ------------------------------------------------------------------------------------------------------
    def revert(self, batch_id):
        """Bring one batch's copies back as the same works on the next End 2 End; every other batch stays out. Reads no
        trials table, so a broken trials night can't block it. Their answers stay until their works are back.
        Safe to run again. Never while an End 2 End is running (it purges the pins of ledgered works)."""
        o, t = self.o, self.t
        require(batch_id and "'" not in batch_id, "BATCH_ID_MISSING")
        mine = f"{o}tombstones WHERE batch_id = '{batch_id}'"
        n = self.count(mine)
        require(n, f"NO_SUCH_BATCH: {batch_id}")
        self.check_backup(batch_id, mine)
        gone = f"(SELECT work_id FROM {mine} AND disposition = 'retire_work')"
        # a kept work that lost its other records since has left too, with its copy's pin
        kept = f"""(SELECT k.doi FROM (SELECT doi FROM {mine} AND disposition = 'remove_record_keep_work') k
          LEFT ANTI JOIN {t['pins']} p ON p.provenance = 'crossref' AND p.native_id = k.doi)"""
        back = f"""(SELECT * EXCEPT (batch_id) FROM {o}backup_pins WHERE batch_id = '{batch_id}'
          AND (work_id IN {gone} OR (provenance = 'crossref' AND native_id IN {kept})))"""
        on = BACKUPS["pins"][1]
        # pins another work ID holds now: a denylisted mirror kept its record but lost its pin, so it got a new ID that never
        # became a work. That ID gives the pin back and loses its keys; a live work's pin is never taken.
        taken = f"(SELECT t.work_id FROM {t['pins']} t JOIN {back} s ON {on} WHERE t.work_id <> s.work_id)"
        live = self.count(f"{taken} x LEFT SEMI JOIN {t['works']} w ON w.id = x.work_id")
        require(live == 0, f"PIN_TAKEN: {live} records of {batch_id} belong to another live work now; nothing changed")
        self.sql(f"DELETE FROM {t['id_map']} WHERE id IN {taken}")
        self.sql(f"""MERGE INTO {t['id_map']} t USING (SELECT * EXCEPT (batch_id) FROM {o}backup_id_map WHERE batch_id = '{batch_id}'
          AND (id IN {gone} OR doi IN {kept})) s ON {BACKUPS['id_map'][1]} WHEN NOT MATCHED THEN INSERT *""")
        self.sql(f"MERGE INTO {t['pins']} t USING {back} s ON {on} "
                 "WHEN MATCHED AND t.work_id <> s.work_id THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        ids = f"(SELECT work_id FROM {mine} AND work_id IS NOT NULL)"
        # off the ledger before any record is let in: the nightly purge drops the pins of ledgered works and refuses their IDs
        self.sql(f"DELETE FROM {t['ledger']} WHERE work_id IN {ids}")
        self.sql(f"DELETE FROM {t['denylist']} WHERE endpoint = '{MIRRORS}' AND work_id IN {ids}")
        # last: from here the next End 2 End lets the records in, so their IDs must already be back
        self.sql(f"UPDATE {o}tombstones SET active = false WHERE batch_id = '{batch_id}'")
        self.counts.update(reverted_batch=batch_id, reverted=n)
        return n

    # -- resolve -----------------------------------------------------------------------------------------------------
    def settle(self):
        """Note which reverted copies are back in a live work: from then on they answer as works, for good."""
        o, t = self.o, self.t
        self.sql(f"""UPDATE {o}tombstones SET restored_at = current_timestamp() WHERE NOT active AND restored_at IS NULL
          AND doi IN (SELECT m.native_id FROM {t['mapped']} m LEFT SEMI JOIN {t['works']} w ON w.id = m.work_id
                      WHERE m.provenance = 'crossref' AND m.native_id IS NOT NULL)""")

    def resolve(self, planned=False, fuse=2000):
        """Tonight's answers, in `resolution_next`: every retired ID and DOI -> the trial that holds its registration now, so merges, splits and registry aliases
        carry through; with `planned`, the copies about to retire too. A number the release doesn't hold keeps its last known
        trial, followed through merges, and counts as `unresolved`; it is `served` only if that trial is released.
        A reverted copy answers until its work is back. `swap` makes them the committed ones."""
        o = self.o
        soon = f"""UNION ALL SELECT doi, registry, registration_number, work_id,
              CASE WHEN disposition = 'retire_work' THEN merged_work_ids END, disposition, trial_id, current_timestamp()
            FROM {o}plan WHERE disposition IN {RETIRED}""" if planned else ""
        self.sql(f"""CREATE OR REPLACE TABLE {o}resolution_next AS
          WITH gone AS (
            SELECT doi, registry, registration_number, work_id, merged_work_ids, disposition, trial_id, retired_at
            FROM {o}tombstones WHERE disposition <> 'hold' AND (active OR restored_at IS NULL) {soon}),
          r AS (
            SELECT g.*, h.trial_id IS NULL AS unresolved,
              coalesce(h.trial_id, a.canonical_id, p.trial_id, g.trial_id) AS now_trial
            FROM gone g
            LEFT JOIN {self.held} h ON h.registry = g.registry AND h.number = g.registration_number
            LEFT JOIN {o}resolution p ON p.doi = g.doi AND p.kind = 'doi'     -- the last run's answer
            LEFT JOIN {self.aliases} a ON a.old_id = coalesce(p.trial_id, g.trial_id)),
          ids AS (
            SELECT concat('https://doi.org/', doi) AS id, 'doi' AS kind, * FROM r
            UNION ALL SELECT concat('https://openalex.org/W', work_id), 'work', * FROM r WHERE disposition = 'retire_work'
            UNION ALL SELECT concat('https://openalex.org/W', m), 'merged_work', r.* FROM r LATERAL VIEW explode(merged_work_ids) e AS m)
          SELECT i.id, i.kind, i.now_trial AS trial_id, i.unresolved, b.id IS NOT NULL AS served, i.doi, i.registry,
            i.registration_number, i.retired_at
          FROM ids i LEFT JOIN {self.trials} b ON b.id = i.now_trial""")
        c = self.one(f"""SELECT count(*) AS n, count(DISTINCT id) AS ids, count_if(kind = 'doi') AS dois,
          count_if(kind = 'doi' AND unresolved) AS unresolved, count_if(NOT served) AS unserved FROM {o}resolution_next""")
        require(int(c.n) == int(c.ids), f"RESOLUTION_NOT_UNIQUE: {c.n} rows, {c.ids} ids; the last answers stand")
        lost = self.count(f"""(SELECT id, doi FROM {o}resolution WHERE served) r
          LEFT ANTI JOIN (SELECT id FROM {o}resolution_next WHERE served) n ON n.id = r.id
          LEFT ANTI JOIN (SELECT doi FROM {o}tombstones WHERE NOT active) t ON t.doi = r.doi""")
        require(lost <= fuse, f"ANSWERS_LOST: {lost} retired IDs would stop answering (limit {fuse}); the last answers stand")
        self.counts.update(answers=int(c.n), dois=int(c.dois), unresolved=int(c.unresolved), unserved=int(c.unserved))

    def swap(self):
        """Make tonight's answers the committed ones, which the snapshot's registry_copies file reads. After `commit`."""
        self.sql(f"CREATE OR REPLACE TABLE {self.o}resolution AS SELECT * FROM {self.o}resolution_next")

    def keep_joined(self, limit=50):
        """A paper that joined a work after its plan and before the End 2 End kept that work alive: the work isn't a trial, so
        it stops answering as one. Only the copy's record stays out."""
        o, t = self.o, self.t
        joined = f"""(SELECT DISTINCT m.work_id FROM {t['mapped']} m
          LEFT SEMI JOIN {o}tombstones x ON x.active AND x.disposition = 'retire_work' AND x.work_id = m.work_id
          LEFT SEMI JOIN {t['works']} w ON w.id = m.work_id
          LEFT ANTI JOIN {o}tombstones l ON l.active AND m.provenance = 'crossref' AND m.native_id = l.doi
          LEFT ANTI JOIN {t['denylist']} d ON d.provenance = m.provenance AND d.native_id_namespace <=> m.native_id_namespace
            AND d.native_id = m.native_id)"""
        n = self.count(joined)
        require(n <= limit, f"JOINED_FUSE: {n} retired works hold another record now (limit {limit}); nothing changed")
        if n:
            self.sql(f"""UPDATE {o}tombstones SET disposition = 'remove_record_keep_work', merged_work_ids = NULL
              WHERE active AND disposition = 'retire_work' AND work_id IN {joined}""")
        self.counts["joined"] = n

    def still_live(self, hours=30):
        """Works this table says are gone that OpenAlex still serves an End 2 End later."""
        self.counts["still_live"] = self.count(f"""{self.o}tombstones t LEFT SEMI JOIN {self.t['works']} w ON w.id = t.work_id
          WHERE t.active AND t.disposition = 'retire_work' AND t.retired_at < current_timestamp() - INTERVAL {int(hours)} HOURS""")

    def answers(self):
        return {r.id: f"https://openalex.org/R{int(r.trial_id)}" for r in
                self.sql(f"SELECT id, trial_id FROM {self.o}resolution_next WHERE served").collect()}

    def held_long(self, days=14):
        """Copies kept out of works for weeks with no trial to answer for them, tonight's release included."""
        return self.count(f"""{self.o}tombstones t LEFT SEMI JOIN {self.o}plan p ON p.doi = t.doi AND p.disposition = 'hold'
          WHERE t.active AND t.disposition = 'hold' AND t.retired_at < current_timestamp() - INTERVAL {int(days)} DAYS""")


def check_dev(tables, index):
    """A run on other tables must not write any production one."""
    writes = ("out", "pins", "id_map", "ledger", "denylist")
    if tables and (index == INDEX or any(tables.get(k, TABLES[k]) == TABLES[k] for k in writes)):
        raise ValueError(f"a dev run names its own index and its own {', '.join(writes)}")


def publish(client, helpers, docs, index=INDEX):
    """Make the index hold exactly `docs` ({old id URL: trial URL}): send new and changed ones, delete the rest, count.
    `resolve` has already refused a night that would lose committed answers."""
    if not client.indices.exists(index=index):
        if not docs:
            return dict(index_docs=0)          # nothing retired yet: the API reads a missing index as "no copies"
        client.indices.create(index=index, mappings=MAPPING, settings={"number_of_shards": 1})
    live = {h["_id"]: h["_source"].get("clinical_trial_id")
            for h in helpers.scan(client, index=index, size=5000, query={"query": {"match_all": {}}, "_source": ["clinical_trial_id"]})}
    send = [k for k, v in docs.items() if live.get(k) != v]
    drop = [k for k in live if k not in docs]
    actions = ([{"_op_type": "index", "_index": index, "_id": k, "_source": {"id": k, "clinical_trial_id": docs[k]}} for k in send]
               + [{"_op_type": "delete", "_index": index, "_id": k} for k in drop])
    for ok, info in helpers.streaming_bulk(client, actions, chunk_size=2000, raise_on_error=False, max_retries=5):
        require(ok or next(iter(info.values())).get("status") == 404, f"BULK_FAILED: {json.dumps(info)[:500]}")
    client.indices.refresh(index=index)
    n = client.count(index=index)["count"]
    require(n == len(docs), f"INDEX_COUNT: {n} answers in {index}, {len(docs)} expected")
    return dict(index_docs=n, sent=len(send), dropped=len(drop))
