"""The last look before a record starts a trial, on made-up records."""
import os
import re
import sys

from test_pair_any import OTHER, side

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import last_look as ll  # noqa: E402
import pair_any as pa  # noqa: E402


def test_picks_reads_the_list_numbers_and_nothing_off_the_list():
    assert ll.picks('{"could_be": [3, 1, 3, 40]}', 33) == [3, 1]
    assert ll.picks('```json\n{"could_be": []}\n```', 33) == []
    assert ll.picks("none of them", 33) is None


def test_numbers_and_acronyms():
    def numbers(text):
        return [x for x in re.findall(ll.NUMBER, text.upper()) if len(x) >= 6 and re.search("[0-9]", x) and not re.search(ll.DATE, x)]
    assert numbers("Project-ID 2099-01440 CCER") == ["2099-01440"]
    assert numbers('["XYZ021601-021", "AB-CDEF-001", "2021-03-04", "12.11.2020", "2021-03-04T10:00", "20210304", 208999]') == ["XYZ021601-021", "AB-CDEF-001", "208999"]
    assert re.findall(ll.ACRONYM, "WALKER-Studie: Behandlung") == ["WALKER"]


def test_who_would_start_a_trial():
    sides = [side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]}), side("nct", "NCT00000001"),
             side("drks", "DRKS00000002", title=OTHER), side("renis", "IS000001", title="Another study altogether")]
    rows = pa.decide(sides)
    assert pa.starting(rows, sides) == {"drks:DRKS00000002", "renis:IS000001"}
    assert pa.starting(rows, sides, waiting={"renis:IS000001"}) == {"drks:DRKS00000002"}


def test_a_record_that_prints_a_number_it_is_not_grouped_with_waits():
    sides = [side("renis", "IS000001", cites={"nct": ["NCT00000009"]}), side("nct", "NCT00000009", title=OTHER, sponsors=["Another Institute"]),
             side("renis", "IS000002", cites={"nct": ["NCT00000001"]}), side("nct", "NCT00000001"), side("renis", "IS000003", title=OTHER)]
    assert pa.printed_elsewhere(pa.decide(sides), sides) == {"renis:IS000001"}
