"""openalex.awards.award_fits_format, the resolver's copy of the tested formats (oxjob #2373).

Its funder lines are copies of the shape-testing lines of the grant-number function (nightly_grants/identity/
udf_award_norm_key.body.sql) and are inlined a second time in FunderResolverFunctions.sql, which creates the live function.
DOE's pattern cut a longer number down in both functions (DE-SC00012567 read as SC0001256); the resolver now carries the
grant-number function's fixed line (oxjob #2485, fc75ad7), word for word. These tests keep the two resolver copies equal and
check DOE on the grant-number function's own real numbers.
"""
import re
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
FUNDERS = HERE.parent
BODY = FUNDERS / "resolver" / "award_fits_format.body.sql"
FUNCTIONS = FUNDERS / "FunderResolverFunctions.sql"
DOE = 4320306084
LINE = re.compile(r"^\s*WHEN funder_id = (\d+) THEN (.*?)\s*$", re.M)


def body_code(text):
    return "\n".join(l.rstrip() for l in text.splitlines() if l.strip() and not l.lstrip().startswith("--"))


def live_code():
    """The function as FunderResolverFunctions.sql creates it: the statement after its CREATE line, to the next cell."""
    text = FUNCTIONS.read_text()
    start = text.index("CREATE OR REPLACE FUNCTION openalex.awards.award_fits_format(")
    stmt = text[start:].split("-- COMMAND ----------")[0]
    return body_code(re.split(r"RETURNS BOOLEAN RETURN\s", stmt, maxsplit=1)[1])


def lines(text):
    return {int(f): b for f, b in LINE.findall(text)}


def test_the_live_function_is_the_body_file():
    assert live_code() == body_code(BODY.read_text())


def sql_literals(expr):
    """The string literals of a SQL expression, unescaped as Spark's parser does (a doubled backslash is one)."""
    return [lit.replace("\\\\", "\\") for lit in re.findall(r"'((?:[^'\\]|\\.)*)'", expr)]


def normalise(number):
    """_n as the function builds it: UPPER(TRIM(award_id)), then its four replacements in order."""
    text = BODY.read_text()
    steps = sql_literals(text[text.rindex("FROM (SELECT"):])
    text = number.strip(" ").upper()
    for pattern, replacement in zip(steps[0::2], steps[1::2]):
        text = re.sub(pattern, replacement, text, flags=re.ASCII)
    return text


def first(pattern, text):
    found = re.search(pattern, text, flags=re.ASCII)
    return found.group(1) if found else None


def fits_doe(number):
    literals = sql_literals(lines(BODY.read_text())[DOE])
    written, joined = [p for p in literals if p.startswith("((")]
    glued_doi, = {p for p in literals if "13039" in p}
    text = re.sub(glued_doi, "", normalise(number), flags=re.ASCII)
    return bool(first(written, text) or first(joined, re.sub(r"^DE(?=[A-Z]{2}[0-9])", "", re.sub("[ -]", "", text))))


# The cases are the grant-number function's (nightly_grants/tests/test_whole_award_numbers.py at fc75ad7, oxjob #2485): the two
# copies read a number the same way, so a number that keys there fits here.
@pytest.mark.parametrize("cited", ["DE-SC00012567", "DE-SC00112704", "desc00012567", "DE-SC-00015476", "DE-AR00001858-1631", "DE-EE0000-1583",
                                   "DE-EE0009424405", "DE-FE00032210", "DE-SC-0000230927", "DE-FC26-08NT0005643", "DE-FG02-11ER1141743",
                                   "ENE2015-68703-C2-1-R"])
def test_a_longer_number_does_not_fit_doe(cited):
    assert not fits_doe(cited)


@pytest.mark.parametrize("cited", ["DE-SC0012567", "desc0012567", "DE–SC0012704", "DE-SC00 12567", "DE-EE0007888-7.6", "DE-SC0014195 0003",
                                   "DE-SC0010064:0011", "DE-NA0002373-1", "DE-FG02-95ER40896", "DE-AC02-05CH11231", "defg0295er40896",
                                   "DE-EE00053210", "DE-EE00078888.3", "DE-FG02-87ER4031 6", "DE-AC02-05CH1123 1",
                                   "DE-AC02-05CH11231 89233218CNA000001", "DE-AC02-06CH11357 5", "AC02-98CH1088 2010-BNL-PM015",
                                   "DE-SC00019140;DE-SC0001293", "DE-FG02-01ER15153-12",
                                   "DE-SC000128810.13039/100000015"])   # a Crossref funder DOI glued to the end is cut off first
def test_doe_numbers_fit_doe(cited):
    assert fits_doe(cited)
