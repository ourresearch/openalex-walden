# Vendored unchanged (text) from oxjobs #1832 work/step4/questions_v2.py for decider_mode student_v2 (oxjob #2948).
# The Jev question the student_v2 bundle's Jev tier asks, on cards that carry the institution's ROR parents, units
# with their own records and related organizations (cardlib.Cards.state_v2). It encodes the affiliations charter's
# rules: assign at the level the string names; a ROR-related organization never brings the university; a unit with
# no record of its own resolves to the institution named with it; a place never names an institution.
# Certified as #2948's labeler teacher (Jev v2 yes -> Opus confirm, EXPLORE § 4); in the live A/B #2 the bundle that
# asks it beat production (EXPLORE § 9).

NAMES_IT_V2 = (
    "Does this affiliation string name the institution shown? Answer yes only if the string names this institution "
    "itself: by any of its names, other names, acronyms or obvious typos, by a former name when the former "
    "organization has no record of its own, or by a school, faculty, college, department, institute, lab or other unit "
    "written with this institution's name that has no record of its own (\"Harvard Medical School\" names Harvard "
    "University). Answer no if the string names only a unit the card lists under \"Units with their own records (ROR "
    "children)\": that record is matched instead and rolls up to this institution later. Answer no if the string names "
    "only an organization the card lists under \"Related but NOT part of it (ROR related)\": an affiliated or university "
    "hospital or medical center is a separate institution even when its name contains this one's (\"University Medical "
    "Center Utrecht\" does not name Utrecht University). Answer no if the string names only a different organization "
    "(including one with a similar name or the same acronym elsewhere), only a place, only a person, or no "
    "organization at all. Several organizations may be listed; answer yes if any of them is this institution. An "
    "acronym counts only when the string does not spell it out as, or attach it to, a different organization. An "
    "organization merely located on the institution's campus, or a fellowship, prize or degree named after it, is not "
    "an affiliation.")
QUESTIONS_V2 = {"names_this_institution": {"type": "noul", "instructions": NAMES_IT_V2}}

PARENT_KEY = "Part of (ROR parent)"
CHILD_KEY = "Units with their own records (ROR children)"
RELATED_KEY = "Related but NOT part of it (ROR related)"
