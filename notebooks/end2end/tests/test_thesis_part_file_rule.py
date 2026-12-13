#!/usr/bin/env python3
"""Offline checks for oxjob #1152 (thesis part files): at four Indonesian EPrints repositories a PDF row whose file is
one part of a thesis (cover, abstrak, BAB I..V, daftar pustaka, ...) no longer opens the thesis record's copy
(CreateSuperLocations, other_fields_for_repo's _thesis_part_file / _thesis_record, read by staging_other_fields_for_repo's
is_oa). No warehouse, no network.

The host and file-name regexes are read from the notebook itself and run here with Python's re (same syntax for these
patterns: groups, classes, a negative lookahead), so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_thesis_part_file_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateSuperLocations.ipynb'


def sql():
    return '\n'.join(''.join(c['source']) for c in json.loads(NB.read_text())['cells'])


def sql_regex(literal):
    """A Spark SQL string literal's text as the regex it becomes ('\\\\.' in the cell is the regex '\\.')."""
    return literal.replace('\\\\', '\\')


def parts():
    text = sql()
    m = re.search(
        r"coalesce\(provenance = 'pdf'\s*\n\s*and lower\(native_id\) rlike '([^']*)'\s*\n"
        r"\s*and regexp_replace\(lower\(regexp_extract\(native_id, '\[\^/\]\+\$', 0\)\), '([^']*)', ' '\)\s*\n"
        r"\s*rlike '([^']*)'\s*\n"
        r"\s*and not lower\(native_id\) rlike '([^']*)', false\) as _thesis_part_file,", text)
    assert m, 'the #1152 _thesis_part_file column is missing or changed shape'
    t = re.search(
        r"coalesce\(provenance in \('repo', 'repo_backfill'\) and lower\(raw_type\) = 'thesis'\s*\n"
        r"\s*and native_id rlike '([^']*)', false\) as _thesis_record,", text)
    assert t, 'the #1152 _thesis_record column is missing or changed shape'
    return [sql_regex(g) for g in m.groups()] + [sql_regex(t.group(1))]


HOST_RX, ESCAPE_RX, PART_RX, WHOLE_RX, RECORD_RX = parts()


def part_file(url):
    """True when the column marks this PDF row (native_id = the file's URL) as a thesis part file."""
    last = re.search(r'[^/]+$', url)
    name = re.sub(ESCAPE_RX, ' ', (last.group(0) if last else '').lower())
    return (re.search(HOST_RX, url.lower()) is not None
            and re.search(PART_RX, name) is not None
            and re.search(WHOLE_RX, url.lower()) is None)


def test_columns_sit_in_other_fields_for_repo_and_feed_is_oa():
    text = sql()
    start = text.index('other_fields_for_repo as (')
    staging = text.index('staging_other_fields_for_repo as (')
    best = text.index('best_other_fields_for_repo as (')
    assert start < text.index('as _thesis_part_file,') < text.index('as _thesis_record,') < staging
    clause = text.index('and (not coalesce(bool_or(_thesis_record), false)', staging)
    assert clause < best
    # the clause closes the copy's is_oa expression, after the #2925 HAL rule
    assert text.index("case when best_pmh like 'oai:HAL:%'", staging) < clause
    assert text.index('x._thesis_part_file)) as is_oa,', clause) < best


def test_part_files_at_the_four_repositories():
    for url in [
        'https://digilib.uin-suka.ac.id/id/eprint/67804/1/22205031050_BAB-I_IV-atau-V_DAFTAR-PUSTAKA.pdf',
        'http://digilib.uin-suka.ac.id/32471/1/11150011%20BAB%20I%2C%20IV%2C%20DAFTAR%20PUSTAKA.pdf',
        'https://repository.unair.ac.id/84090/1/Abstrak%20TB%2011%2019%20Tah%20p.pdf',
        'https://repository.unair.ac.id/147031/1/021918066310%20HALAMAN%20I.pdf',
        'http://repository.unair.ac.id/85970/3/Dis.%20K.%2023-19%20Sar%20m%20DAFTAR%20PUSTAKA.pdf',
        'https://repository.uin-suska.ac.id/82461/2/GABUNGAN%20KECUALI%20BAB%20IV.pdf',
        'https://repository.uin-suska.ac.id/16102/1/1.%20COVER__2018280IH.pdf',
        'http://repository.uin-suska.ac.id/20037/7/7.%20BAB%20II.pdf',
        'https://repository.uin-suska.ac.id/1/1/skripsi_12150412231_tanpabab4.pdf',
        'https://repository.uin-suska.ac.id/1/1/1.%20sampul%20depan.pdf',
        'https://repository.trunojoyo.ac.id/id/eprint/4203/1/TRUNOJOYO-Thesis-14819-abstrak.pdf',
        'https://repository.trunojoyo.ac.id/4712/2/TRUNOJOYO-Tugas%20Akhir-23495-Chapter%201.pdf',
        'https://repository.trunojoyo.ac.id/1/1/trunojoyo-tugas%20akhir-4578-090411100088_abstract_toc.pdf',
        'https://repository.unair.ac.id/1/1/1.%20NIM%203172122004%20ccover.pdf',
        'https://repository.unair.ac.id/1/1/4.%20bab%20ipendahuluan.pdf',
    ]:
        assert part_file(url), url


def test_whole_files_and_titles_stay():
    for url in [
        # a full text by its name
        'https://repository.unair.ac.id/1415/1/gdlhub-gdl-s1-2013-mulyarahar-23618-12.FULLTEXT.pdf',
        'https://repository.uin-suska.ac.id/1/1/SKRIPSI%20LENGKAP.pdf',
        'https://repository.unair.ac.id/1/1/Full%20text%20TB%2011%2019%20Tah%20p.pdf',
        # a file named by its title: part words inside other words are not parts
        'https://repository.unair.ac.id/1/1/intracameral%20injection%20improve%20recovery%20in%20phacoemulsified%20.pdf',
        'https://repository.uin-suska.ac.id/1/1/ptk%20discovery%20learning%20-%20arfana%20yanti.pdf',
        'https://digilib.uin-suka.ac.id/1/1/studying%20television%20coverages.pdf',
        'https://repository.unair.ac.id/1/1/warung%20kebab-ii%20surabaya.pdf',
        # a file named by its author, no part word
        'https://repository.unair.ac.id/131371/1/DHINA%20WIDAYATI.pdf',
    ]:
        assert not part_file(url), url


def test_other_repositories_are_untouched():
    for url in [
        'https://digilib.unimed.ac.id/53677/1/1.%20NIM%202173311053%20COVER.pdf',      # Unimed: some records publish every part
        'https://repository.unpas.ac.id/32739/1/BAB%201.pdf',                          # Pasundan: same
        'https://eprints.umm.ac.id/52300/43/BAB%201.pdf',                               # unread
        'https://hal.science/hal-01/document/abstract.pdf',
    ]:
        assert not part_file(url), url


def test_only_thesis_records_of_the_four_repositories():
    for pmh in ['oai:repository.unair.ac.id:84090', 'oai:digilib.uin-suka.ac.id:67804',
                'oai:repository.uin-suska.ac.id:82461', 'oai:repository.trunojoyo.ac.id:4712']:
        assert re.search(RECORD_RX, pmh), pmh
    for pmh in ['oai:digilib.unimed.ac.id:53677', 'oai:repository.unpas.ac.id:32739', 'oai:HAL:hal-01',
                'oai:x.repository.unair.ac.id:1']:
        assert not re.search(RECORD_RX, pmh), pmh


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
