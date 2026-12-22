"""One door (oxjob #2952): the grant backfills queue PDF texts and the tagger tags them through every step.

NightlyGrants' pdf_backfill and the manual BackfillPdfAwardMatches find a funder's new grant numbers in texts tagged before its
feed arrived. They file nothing: they queue the texts (openalex.pdf.retag_queue), and the next Tag Pdf Awards run takes at most
2,000 of their works (step 1r) while the name matcher has room, tags them with the night's own PDFs (step 2's union) and takes them off the queue at the end
(step 5q), so a backfill pair gets the same checks as any other (5p, 5s, 5r, 5a, 5b)."""
import pathlib
import re

AWARDS = pathlib.Path(__file__).resolve().parents[1]
TAGGER = (AWARDS / "TagPdfAwardsIncremental.sql").read_text()
MANUAL = (AWARDS / "BackfillPdfAwardMatches.sql").read_text()
NIGHTLY = (AWARDS / "nightly_grants" / "lib" / "pdf_backfill.py").read_text()


def code(sql):
    return "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))


def cell_with(needle, text=TAGGER):
    cells = [c for c in text.split("-- COMMAND ----------") if needle in c]
    assert len(cells) == 1, needle
    return " ".join(code(cells[0]).split())


def at(needle):
    i = TAGGER.find(needle)
    assert i >= 0, needle
    return i


def test_the_queue_is_made_in_step_0_before_the_run_starts():
    ddl = cell_with("CREATE TABLE IF NOT EXISTS openalex.pdf.retag_queue")
    assert "(work_id BIGINT, all_sections STRING, queued_at TIMESTAMP, reason STRING)" in ddl
    assert at("CREATE TABLE IF NOT EXISTS openalex.pdf.retag_queue") < at("Step 1: Stamp run_cutoff")


def test_step_1r_takes_at_most_2000_works_oldest_first_queued_before_the_cutoff():
    take = cell_with("CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS")
    assert "ORDER BY min(q.queued_at), q.work_id LIMIT 2000" in take
    assert take.count("WHERE q.queued_at < cp.run_cutoff") == 2          # the works taken, and their texts
    assert at("Step 1: Stamp run_cutoff") < at("CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS")
    assert at("CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS") < at("CREATE OR REPLACE TEMP VIEW funder_sections AS")


def test_step_2_adds_the_queued_texts_as_pdf_texts_without_tags_or_sentences():
    view = cell_with("CREATE OR REPLACE TEMP VIEW funder_sections AS")
    assert view.rstrip(";").endswith(
        "UNION ALL SELECT work_id, '' AS funders, '' AS acknowledgement, '' AS funding, all_sections, 'pdf' AS source, "
        "CAST(array() AS ARRAY<STRING>) AS funder_tags, '' AS pdf_title, CAST(array() AS ARRAY<STRING>) AS pdf_surnames, "
        "true AS retag FROM (SELECT DISTINCT work_id, all_sections FROM openalex.pdf.retag_queue_run)")
    # every other branch is not a queued text
    assert view.count("false AS retag") == 2 and view.count("true AS retag") == 1


def top_level_columns(branch):
    """How many columns the last top-level SELECT of a UNION branch lists (commas outside brackets and quotes)."""
    depth, quote, starts, cols = 0, False, [], None
    for i, ch in enumerate(branch):
        if ch == "'":
            quote = not quote
        elif not quote and ch in "([":
            depth += 1
        elif not quote and ch in ")]":
            depth -= 1
        elif not quote and depth == 0 and branch.startswith("SELECT ", i):
            starts.append(i)
    s = starts[-1] + len("SELECT ")
    depth, quote, commas = 0, False, 0
    for i in range(s, len(branch)):
        ch = branch[i]
        if ch == "'":
            quote = not quote
        elif not quote and ch in "([":
            depth += 1
        elif not quote and ch in ")]":
            depth -= 1
        elif not quote and depth == 0 and ch == ",":
            commas += 1
        elif not quote and depth == 0 and branch.startswith(" FROM ", i):
            return commas + 1
    raise AssertionError("no FROM after the last SELECT")


def test_every_branch_of_step_2_lists_the_same_columns():
    # a column added to one branch only fails the whole run (pdf_title and pdf_surnames came with #3124's step 5e on 17 Dec)
    view = cell_with("CREATE OR REPLACE TEMP VIEW funder_sections AS").rstrip(";")
    counts = [top_level_columns(b) for b in view.split(" UNION ALL ")]
    assert len(counts) == 3 and len(set(counts)) == 1, counts


def test_step_5e_leaves_the_queued_texts_out():
    # read by 5e when first parsed, with the PDF's title and authors; the queue carries neither, and a text naming nobody passes.
    # By the row's flag, not by its text: a fresh PDF with the same text is read (test_tag_pdf_grant_dois runs both cases)
    mentions = cell_with("CREATE OR REPLACE TABLE openalex.pdf.grant_doi_mentions_run AS")
    assert "FROM openalex.pdf.funder_sections_run WHERE NOT retag AND source NOT IN ('pdf_sentence', 'pdf_sentence_open')" in mentions
    assert "retag_queue" not in mentions


def test_step_5q_takes_them_off_the_queue_after_5b_files_and_before_the_checkpoint_moves():
    merge = cell_with("MERGE INTO openalex.pdf.retag_queue q")
    assert ("USING openalex.pdf.retag_queue_run r ON q.work_id = r.work_id AND q.all_sections = r.all_sections "
            "AND q.queued_at = r.queued_at WHEN MATCHED THEN DELETE") in merge
    assert at("INSERT INTO openalex.pdf.grobid_award_matches") < at("MERGE INTO openalex.pdf.retag_queue q")
    assert at("MERGE INTO openalex.pdf.retag_queue q") < at("Step 6: Advance checkpoint")


def test_only_steps_1r_and_5q_read_the_queue():
    users = [c for c in TAGGER.split("-- COMMAND ----------") if re.search(r"openalex\.pdf\.retag_queue\b(?!_run)", code(c))]
    assert len(users) == 3          # step 0's DDL, step 1r, step 5q


def test_the_backfills_queue_and_file_nothing_themselves():
    assert "INSERT INTO openalex.pdf.grobid_award_matches" not in code(MANUAL)
    assert "INSERT INTO openalex.pdf.retag_queue (work_id, all_sections, queued_at, reason)" in code(MANUAL)
    assert "INSERT INTO {t['retag_queue']} (work_id,all_sections,queued_at,reason)" in NIGHTLY
    assert "INSERT INTO {t['grobid']}" not in NIGHTLY


def test_queued_texts_are_built_like_the_taggers_own_pdf_texts():
    """A queued text must equal the text the tagger builds from the same XML, or a pair filed from it would not match the
    pair the tagger files from that PDF. All three read the same tag, acknowledgement and funding regexes, and join them the
    same way (the tag list joined by ', ', then concat_ws(' ', tags, acknowledgement, funding))."""
    regexes = ["'<funder[^>]*>(.*?)</funder>'", "'<orgName[^>]*>([^<]+)</orgName>'",
               "'<div[^>]*type=\"acknowledgement\"[^>]*>(.*?)</div>'", "'<div[^>]*type=\"funding\"[^>]*>(.*?)</div>'",
               "'<[^>]+>', ' '"]
    step2 = cell_with("CREATE OR REPLACE TEMP VIEW funder_sections AS")
    manual = cell_with("CREATE OR REPLACE TABLE openalex.pdf.backfill_funder_sections", MANUAL)
    nightly = " ".join(NIGHTLY[NIGHTLY.index('c.artifact("pdfbf_sections"'):NIGHTLY.index('c.artifact("pdfbf_matches"')].split())
    for text in (step2, manual, nightly.replace(",'", ", '")):
        for r in regexes:
            assert r in text.replace("','", "', '"), r
    assert "concat_ws(' ', funders, acknowledgement, funding)" in step2 and "array_join(funder_tags, ', ') AS funders" in step2
    assert "concat_ws(' ', funders, acknowledgement, funding) AS all_sections" in manual
    assert "concat_ws(' ',funders,acknowledgement,funding) AS all_sections" in nightly


def test_step_1r_takes_nothing_while_the_name_matcher_is_behind():
    # the queued texts' names become claims (step 3a); the matcher takes 200,000 a run, oldest first, and the 17 Dec backfill
    # alone gave 237,680: the queue waits while 100,000 or more claims wait for the matcher (dev check od18b, 18 Dec)
    take = cell_with("CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS")
    assert "SELECT count(*) < 100000 AS has_room FROM openalex.pdf.funder_claims c" in take
    assert "WHERE q.queued_at < cp.run_cutoff AND m.has_room" in take
    # waiting = step 3a's own rule for a claim that stays queued, before it applies the matcher's latest answers: a claim the
    # matcher answered overnight doesn't count, or the whole previous day's claims would hold the queue every morning (Codex, 18 Dec)
    assert ("WHERE c.decision IS NULL AND (fr.mention_id IS NULL OR (fr.matcher_status IS NULL AND ((fr.hold_reason IS NULL "
            "AND fr.funder_id IS NULL) OR fr.hold_reason = 'awaiting_matcher')))") in take
    decide = cell_with("WHEN MATCHED AND w.decision IS NULL THEN UPDATE SET w.decision = d.decision")
    assert ("WHEN (a.answered IS NULL OR (a.matcher_status IS NULL AND (a.hold_reason IS NULL OR a.hold_reason = 'awaiting_matcher'))) "
            "AND a.found_at >= cp.run_cutoff") in decide and "WHEN a.funder_id IS NOT NULL AND a.hold_reason IS NULL THEN 'keep'" in decide


def test_the_claims_table_is_made_in_step_0_before_step_1r_reads_it():
    # a fresh schema's first run reads it in step 1r (Codex, 18 Dec)
    assert at("CREATE TABLE IF NOT EXISTS openalex.pdf.retag_queue ") < at("CREATE TABLE IF NOT EXISTS openalex.pdf.funder_claims (")
    assert at("CREATE TABLE IF NOT EXISTS openalex.pdf.funder_claims (") < at("CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS")
    assert TAGGER.count("CREATE TABLE IF NOT EXISTS openalex.pdf.funder_claims (") == 1
