"""A funder's number is read whole, never cut out of a longer one (oxjob #2485, 16 Dec 2026). Real numbers from papers: DOE's
DE-SC00012567 was read as SC0001256, a city's energy grant."""
import re

import pytest

from test_cihr_award_key import FUNDERS, normalise, sql_literals


def first(pattern, text):
    found = re.search(pattern, text, flags=re.ASCII)
    return found.group(1) if found else None


def doe_key(number):
    literals = sql_literals(FUNDERS["DOE"]["xkey"])
    written, joined = [p for p in literals if p.startswith("((")]
    glued_doi, = {p for p in literals if "13039" in p}
    text = re.sub(glued_doi, "", normalise(number))
    key = first(written, text)
    if key:
        return re.sub("[ -]", "", key)
    return first(joined, re.sub(r"^DE(?=[A-Z]{2}[0-9])", "", re.sub("[ -]", "", text)))


@pytest.mark.parametrize("cited", ["DE-SC00012567", "DE-SC00112704", "desc00012567", "DE-SC-00015476", "DE-AR00001858-1631", "DE-EE0000-1583",
                                   "DE-EE0009424405", "DE-FE00032210", "DE-SC-0000230927", "DE-FC26-08NT0005643", "DE-FG02-11ER1141743", "ENE2015-68703-C2-1-R"])
def test_a_longer_number_is_no_doe_number(cited):
    assert doe_key(cited) is None


@pytest.mark.parametrize("cited,key", [
    ("DE-SC0012567", "SC0012567"), ("desc0012567", "SC0012567"), ("DE–SC0012704", "SC0012704"), ("DE-SC00 12567", "SC0012567"),
    ("DE-EE0007888-7.6", "EE0007888"), ("DE-SC0014195 0003", "SC0014195"), ("DE-SC0010064:0011", "SC0010064"), ("DE-NA0002373-1", "NA0002373"),
    ("DE-FG02-95ER40896", "FG0295ER40896"), ("DE-AC02-05CH11231", "AC0205CH11231"), ("defg0295er40896", "FG0295ER40896"),
    ("DE-EE00053210", "EE0005321"), ("DE-EE00078888.3", "EE0007888"),                              # 0004 and up: the last digit is one too many
    ("DE-FG02-87ER4031 6", "FG0287ER40316"), ("DE-AC02-05CH1123 1", "AC0205CH11231"),              # a space inside the serial
    ("DE-AC02-05CH11231 89233218CNA000001", "AC0205CH11231"), ("DE-AC02-06CH11357 5", "AC0206CH11357"),
    ("AC02-98CH1088 2010-BNL-PM015", "AC0298CH1088"), ("DE-SC00019140;DE-SC0001293", "SC0001293"),
    ("DE-SC000128810.13039/100000015", "SC0001288"),           # a Crossref funder DOI glued to the number
    ("DE-FG02-01ER15153-12", "FG0201ER15153"),                 # the suffix was read as the number's sixth digit
])
def test_doe_numbers_key_without_their_suffix(cited, key):
    assert doe_key(cited) == key
