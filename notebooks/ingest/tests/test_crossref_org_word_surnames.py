"""People whose name holds an organisation word stay authors (oxjob #1963).

`is_valid_author` in notebooks/ingest/Crossref.py drops affiliation lines that publishers deposit as Crossref authors
("Kazan | University"). Its keyword match also dropped real people: Frédéric Hospital, Lawrence A. Corp, Jaume Company,
Carolina Duarte-Hospital, Mary Centrella, Estelle Lhospital (INRAE's 13 works, 2 Nov 2026). Since #1963 an entry the
filter would drop is kept when `is_person_with_org_word_name` says it is a person. These cases run a Python mirror of
both functions on the notebook's own pattern strings. The patterns are Java regexes; the third-party `regex` module
reads the constructs they use (\\p{Lu}, scoped (?i:...), look-behind) the same way, so the mirror needs it and skips
without it. The structure checks always run. CI does not run pytest.

    pip install regex && python3 notebooks/ingest/tests/test_crossref_org_word_surnames.py   # or: pytest -q this file
"""
import ast
import os
import sys

HERE = os.path.dirname(__file__)
NB = os.path.join(HERE, "..", "Crossref.py")
OLD = ("INSTITUTION_KEYWORDS_PATTERN_NO_SCHOOL_CENTER", "INSTITUTION_KEYWORDS_PATTERN")
NEW = ("PERSON_ORG_STRONG", "_PERSON_AMBIGUOUS", "PERSON_ORG_JOINED", "PERSON_ORG_WORD_ANY", "PERSON_ORG_WORD_FAMILY",
       "PERSON_FAMILY_SHAPE", "_PERSON_GIVEN_TOKEN", "PERSON_GIVEN_SHAPE", "PERSON_ORG_CONTEXT")

# (given, family, orcid) the Jan 2026 filter drops and #1963 keeps: INRAE's 13 works (evidence CSV) and the class
KEPT = [
    ("Jaume", "Company", ""),                 # 10.1007/s11368-022-03203-1, W4224225904
    ("Estelle", "Lhospital", ""),             # 10.1016/j.cmi.2023.04.020, W4366813939
    ("Carolina", "Duarte-Hospital", ""),      # 10.1016/j.envint.2020.105568, W3008218927
    ("Carolina", "Duarte Hospital", ""),      # 10.1016/j.envint.2025.109503, W4410031254
    ("C.", "Duarte-Hospital", ""),            # 10.1016/j.toxlet.2024.07.534, W4402137371
    ("C. Duarte", "Hospital", ""),            # 10.1016/j.toxlet.2024.07.547, W4402146758
    ("Frédéric", "Hospital", ""),             # 10.1016/j.ympev.2020.107044, W3112500000 (and two PLOS ONE works)
    ("Rafel", "Socias i Company", ""),        # 10.1038/s41438-020-00444-4, W3116322184
    ("L.", "Corp", ""),                       # 10.1051/0004-6361/202038649, W3097684409
    ("Mary", "Centrella", ""),                # 10.1073/pnas.1800042115, W2887713204
    ("Lawrence A.", "Corp", ""),              # 10.1111/gcb.14097, W2792518575
    ("Mustafa", "Inc", ""),                   # Mustafa İnç, deposited without the dotless i
    ("Jacqueline R.", "Center", ""),
    ("M. Laurin", "Council", ""),
    ("Marc", "Huertas-Company", ""),
    ("Joan Antoni", "Gómez-Hospital", ""),
    ("M.-A.", "Hospital", ""),
    ("J.B.", "Company", ""),
    ("Carolina", "Acosta Hospitaleche", ""),
    ("W. T.", "Councilman", ""),
    ("P.", "Lacentre", ""),
    ("MUSTAFA", "INC", "https://orcid.org/0000-0000-0000-0000"),  # an ORCID makes a person of a capitals-only name
]

# entries the filter drops and must keep dropping: affiliation lines and organisations deposited as given/family
DROPPED = [
    ("Kazan", "University", ""),
    ("Department of Medicine", "University of X", ""),
    ("", "KazanUniversity", ""),
    ("Acme", "Corporation", ""),
    ("Abbott", "Ltd", ""),
    ("Mayo", "Clinic", ""),
    ("Royal Free", "Hospital", ""),
    ("Peterborough City", "Hospital", ""),
    ("Campbell Soup", "Company", ""),
    ("Lockheed Martin Space Systems", "Company", ""),
    ("Swiss National Science", "Foundation", ""),
    ("Florida", "Museum of Natural History", ""),
    ("Allen", "Institute for Brain Science", ""),
    ("", "ResearchCenter", ""),
    ("", "CenterofRAS", ""),
    ("Bill", "School", ""),
    ("Clinical", "Trials", ""),
    ("COPE", "Council", ""),
    ("Cardiovascular", "Center", ""),
    ("Editors", "Rijksmuseum researchers", ""),
    ("ALICE", "Collaboration", "https://orcid.org/0000-0000-0000-0000"),
]

# Known misses (organisations shaped like "First | Surname-word", kept since #1963): "Abnova | Corp" (104 entries),
# "Groote Schuur | Hospital", "Pilgrim | Hospital", "Roosevelt | Hospital". The dry run of 4 Dec 2026 judged 192 of
# 200 random kept entries people; these are the rest's kind. Not asserted either way.

# the filter already keeps these; #1963 must not change that
STILL_KEPT = [("Jennifer", "Smith", ""), ("A.", "Schooler", ""), ("Anna", "Centerwall", "")]


def nodes(names, src):
    return [n for n in ast.parse(src).body
            if isinstance(n, ast.Assign) and any(getattr(t, "id", "") in names for t in n.targets)]


def value(node, ns):
    """The pattern constants are string literals joined with +, some through an earlier constant's name."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return value(node.left, ns) + value(node.right, ns)
    if isinstance(node, ast.Name):
        return ns[node.id]
    raise AssertionError(f"pattern constant is not a plain string expression: {ast.dump(node)[:80]}")


def load():
    src = open(NB, encoding="utf-8").read()
    ns = {}
    body = nodes(OLD + NEW, src)
    assert len(body) == len(OLD + NEW), "Crossref.py must define the #1963 and Jan 2026 patterns at top level"
    for n in body:
        ns[n.targets[0].id] = value(n.value, ns)
    return src, ns


def mirror(regex, ns):
    """Python mirrors of is_valid_author (given/family branch) and is_person_with_org_word_name."""
    def rl(s, p):
        return regex.search(p, s) is not None

    def old_valid(given, family):
        fam = (rl(family, ns["INSTITUTION_KEYWORDS_PATTERN_NO_SCHOOL_CENTER"]) or rl(family, r"(?i)^School$")
               or rl(family, r"(?i)Schoolof") or rl(family, r"(?i)Center$") or rl(family, r"(?i)Centerof"))
        name_only = given.strip() == "" and family.strip() == ""
        return not (fam or rl(given, ns["INSTITUTION_KEYWORDS_PATTERN"])) or name_only

    def person(given, family, orcid):
        org_family = (rl(family, ns["PERSON_ORG_STRONG"]) or rl(family, ns["PERSON_ORG_WORD_FAMILY"])
                      or rl(family, ns["PERSON_ORG_JOINED"]))
        org_given = (rl(given, ns["PERSON_ORG_STRONG"]) or rl(given, ns["PERSON_ORG_WORD_ANY"])
                     or rl(given, ns["PERSON_ORG_JOINED"]))
        return (given.strip() != "" and rl(family, ns["PERSON_FAMILY_SHAPE"])
                and (orcid != "" or rl(given, ns["PERSON_GIVEN_SHAPE"]))
                and not org_family and not org_given
                and not rl(family, ns["PERSON_ORG_CONTEXT"]) and not rl(given, ns["PERSON_ORG_CONTEXT"]))

    return old_valid, person


def test_structure():
    src, ns = load()
    assert "| is_person_with_org_word_name(author)" in src.split("def is_valid_author")[1].split("\ndef ")[0]
    for k in NEW:
        # a mid-pattern (?i) means different things in Java and Python: the #1963 patterns use scoped (?i:...) only
        assert "(?i)" not in ns[k], k


def test_cases():
    try:
        import regex
    except ImportError:
        print("skip: pip install regex to run the pattern cases")
        return
    _, ns = load()
    old_valid, person = mirror(regex, ns)
    for g, f, o in KEPT:
        assert not old_valid(g, f), ("the Jan 2026 filter keeps it already", g, f)
        assert person(g, f, o), ("dropped", g, f)
    for g, f, o in DROPPED:
        assert not old_valid(g, f), ("the Jan 2026 filter keeps it", g, f)
        assert not person(g, f, o), ("kept", g, f)
    for g, f, o in STILL_KEPT:
        assert old_valid(g, f) or person(g, f, o), (g, f)


if __name__ == "__main__":
    test_structure()
    test_cases()
    print("ok")
    sys.exit(0)
