"""Does a DataCite record that declares `Reviews` really review the other work? (oxjob #2481, 29 Dec 2026)

CreateWorkReviewLinks step 3c admits a declared review when the reviewing record is typed a review. A review typed as something
else (a Preprint, a JournalArticle, a Dataset holding an audit) is read by Claude, one declared pair at a time, with this
question. JudgeReviewLinks.py asks it for new pairs every day and keeps the answers in openalex.works.review_link_judgments;
step 3c admits the pairs answered "review".

What counts as right (policy, not this file's to change): the link type's own definition, https://api.openalex.org/link-types/review,
an evaluation of that specific work, by its own authors or anyone else, such as a peer review, preprint review, book review or
audit (a literature review article is the work type review, not this link); a replication of one paper's results is a review of
it; an answer to a review reviews that review; and an AI review needs a named person who is responsible for it (RULINGS § 3
'Reviews, who wrote it', 'Reviews, authors' responses', 'Reviews, AI findings on papers').
Eval: oxjobs working/review-links/evidence/not_typed_review_judge_2026-12-29.md (version 2, which dropped "by someone other than its authors", at its end). Change the question, model or effort: raise
VERSION (every pair is asked again) and rerun that eval first.
"""
import hashlib

VERSION = 2
MODEL = "claude-opus-5-5"
EFFORT = "medium"

SYSTEM = """You check links in OpenAlex, an index of scholarly works. A link says that work A reviews work B. The person who deposited one of the two records declared the link, and depositors often set it loosely. Decide whether A really is a review of B.

A review of B is an evaluation of that specific work: A's main purpose, or one of its stated main purposes, is to assess B. It counts whoever wrote it, B's own authors included, whatever A is called and whatever language it is in:
- a peer review, referee report, editor's decision or recommendation of B;
- a book review of B, also when A covers two or three books and B is one of them;
- a comment, response, rebuttal or commentary that evaluates B;
- an answer to a review, when B is the review it answers;
- an audit, a fact check, an error report, or a replication, reproduction or check of B's results.

Not a review of B:
- A is a new version, companion, sequel, supplement or correction notice of B, another part of the same series, or a protocol for a check of B that is still to be done;
- A answers somebody's review of B rather than B itself: the authors' reply to a review is not a review of the paper, even when it defends or rechecks the paper's results;
- A uses, cites, extends, applies, summarizes, translates, teaches or is inspired by B, or gives B as background or evidence for its own argument;
- A is a survey, a literature review or a research article that covers or cites B, and assessing B is not one of its main purposes;
- A is data, code, minutes, a questionnaire, a talk or an interview that goes with B or with a review of B, and does not itself give the assessment;
- the link is backwards (B is the review and A the work reviewed), or A and B are the same work;
- A and B have nothing to do with each other.

Answer "no_named_person" when A does review B but every author on A's byline is an AI system or a bot (ChatGPT, Gemini, "Review Bot"), whatever name it goes by: a person has to take responsibility for a review. A person beside the AI on the byline is enough for "review", and so is a byline that merely looks unusual.

Ask the same of every pair, whether or not A and B share an author: an audit of B is a review of B whoever did it, and a sequel is not. The "not a review" cases win over the examples of reviews.

Judge from the two records only. A title that names B and calls itself a review, comment, critique, audit or replication is enough, unless the rest of the record says otherwise. If the records don't let you tell, answer "unsure"."""

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["reason", "answer"],
    "properties": {
        "reason": {"type": "string", "description": "One short sentence: what A is, and why it is or isn't a review of B."},
        "answer": {"type": "string", "enum": ["review", "no_named_person", "not_review", "unsure"]},
    },
}


def _field(label, value, limit):
    value = " ".join(str(value or "").split())
    return f"{label}: {value[:limit] or '(none)'}"


def card(p):
    """p: a dict with o_* (work A, the declared review) and t_* (work B, the declared reviewed work)."""
    lines = []
    for name, k in (("WORK A, the declared review", "o_"), ("WORK B, the declared reviewed work", "t_")):
        lines += [name, _field("Title", p.get(k + "title"), 500), _field("Authors", p.get(k + "authors"), 400),
                  _field("Date", p.get(k + "date"), 10), _field("Record type", p.get(k + "type"), 60),
                  _field("Abstract or description", p.get(k + "abstract"), 3000 if k == "o_" else 900), ""]
    return "\n".join(lines).strip()


def request(p):
    return {"model": MODEL, "max_tokens": 4000, "system": SYSTEM,
            "messages": [{"role": "user", "content": card(p)}],
            "output_config": {"effort": EFFORT, "format": {"type": "json_schema", "schema": SCHEMA}}}


TABLE_SQL = """CREATE TABLE IF NOT EXISTS openalex.works.review_link_judgments (origin_work_id BIGINT, target_work_id BIGINT, answer STRING,
  reason STRING, card_hash STRING, version INT, model STRING, judged_at TIMESTAMP)
  COMMENT 'oxjob #2481: is a declared review whose record is not typed a review really one? review, no_named_person, not_review or unsure (notebooks/review_links); CreateWorkReviewLinks serves the ones answered review'"""

# The pairs step 3c needs an answer for ('not typed a review', with or without a shared author; the same work twice is already out), and every pair already
# answered, so a record that changed since (card_hash) is read again.
PAIRS_SQL = """-- oxjob 2481
WITH d AS (
  SELECT p.origin_work_id, p.target_work_id, max(p.review_record_type) AS record_type
  FROM openalex.works.work_review_links_datacite p
  WHERE drop_reason IN ('not typed a review', 'not typed a review, shared author')
     OR EXISTS (SELECT 1 FROM openalex.works.review_link_judgments j WHERE j.origin_work_id = p.origin_work_id AND j.target_work_id = p.target_work_id)
  GROUP BY ALL
),
w AS (
  SELECT id, title, type, string(publication_date) AS date, regexp_replace(substr(abstract, 1, 6000), '<[^>]+>', ' ') AS abstract,
         concat_ws('; ', transform(slice(authorships, 1, 8), a -> coalesce(a.raw_author_name, a.author.display_name))) AS authors
  FROM openalex.works.openalex_works WHERE id IN (SELECT origin_work_id FROM d UNION SELECT target_work_id FROM d)
)
SELECT d.origin_work_id, d.target_work_id,
       o.title AS o_title, o.authors AS o_authors, o.date AS o_date, coalesce(nullif(d.record_type, ''), o.type) AS o_type, o.abstract AS o_abstract,
       t.title AS t_title, t.authors AS t_authors, t.date AS t_date, t.type AS t_type, t.abstract AS t_abstract
FROM d JOIN w o ON o.id = d.origin_work_id JOIN w t ON t.id = d.target_work_id"""


def card_hash(p):
    return hashlib.sha256(card(p).encode()).hexdigest()[:16]
