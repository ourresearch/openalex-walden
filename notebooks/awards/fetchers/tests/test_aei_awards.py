"""Offline checks for the AEI finder fetcher."""
import sys
from pathlib import Path as _Path

sys.path.insert(0, str(_Path(__file__).resolve().parents[1] / "lib"))
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from award_schemas import AEI_SCHEMA
import aei_awards as aei

HEADER = ";".join(['Año', 'Convocatoria', 'Referencia', 'Género', 'Área', 'Subárea', 'Título', 'C.I.F.', 'Entidad',
                   'CC.AA.', 'Provincia', '"€ Conced."', 'Resumen'])


def line(year, ref, title='EL ENJUICIAMIENTO PENAL', amount='24.200,00', cif='Q9150016E',
         entity='UNIVERSIDAD PABLO DE OLAVIDE, DE SEVILLA', summary='TEMA: PLANTEAMIENTO\r\nUNO DE LOS DEFICITS',
         call='Proyectos de I+D (Excelencia / Generación de Conocimiento)', gender='HOMBRE', region='ANDALUCIA',
         province='SEVILLA'):
    return (f'{year};"{call}";{ref};{gender};Derecho;Derecho;"{title}";{cif};"{entity}";{region};{province};{amount};'
            f'"{summary}"')


def export(year, lines):
    return '\ufeff' + HEADER + '\r\n' + '\r\n'.join(lines) + '\r\n'


def finder_html(years):
    options = ''.join(f'<option value="{y}">{y}</option>' for y in sorted(years, reverse=True))
    return (f'<form><select name="year" id="edit-year"><option value="All">- Cualquiera -</option>{options}</select>'
            f'<select name="convocatory"><option value="2014">not a year list</option></select></form>')


class Parsing(unittest.TestCase):
    def test_finder_years_reads_only_the_year_select(self):
        self.assertEqual(aei.finder_years(finder_html(range(2008, 2027))), list(range(2008, 2027)))

    def test_finder_years_refuses_a_short_list(self):
        with self.assertRaises(ValueError):
            aei.finder_years(finder_html([2024, 2025]))

    def test_amounts_in_spanish_format(self):
        self.assertEqual(aei.amount_eur('24.200,00'), 24200.0)
        self.assertEqual(aei.amount_eur('1.193.305,09'), 1193305.09)
        self.assertEqual(aei.amount_eur('950'), 950.0)
        for bad in ('', '24,200.00', 'n/a', '1.2.3'):
            with self.assertRaises(ValueError):
                aei.amount_eur(bad)

    def test_row_fields_gender_dropped_title_dash_null_summary_line_breaks_kept(self):
        rows = aei.read_year(export(2014, [line(2014, 'DER2014-53816-P'),
                                           line(2014, 'RYC-2014-14956', title='-', summary='', gender='MUJER')]), 2014)
        self.assertEqual(len(rows), 2)
        first, second = rows
        self.assertEqual(first['reference'], 'DER2014-53816-P')
        self.assertEqual(first['amount'], 24200.0)
        self.assertEqual(first['summary'], 'TEMA: PLANTEAMIENTO\nUNO DE LOS DEFICITS')
        self.assertIsNone(second['title'])
        self.assertIsNone(second['summary'])
        self.assertNotIn('gender', first)
        self.assertFalse(any('HOMBRE' in str(v) or 'MUJER' in str(v) for r in rows for v in r.values()))

    def test_refuses_changed_header_wrong_year_missing_reference_bad_field_count(self):
        with self.assertRaises(ValueError):
            aei.read_year('\ufeffAño;Convocatoria\r\n2014;x\r\n', 2014)
        with self.assertRaises(ValueError):
            aei.read_year(export(2014, [line(2015, 'DER2015-1-P')]), 2014)
        with self.assertRaises(ValueError):
            aei.read_year(export(2014, [line(2014, ' ')]), 2014)
        with self.assertRaises(ValueError):
            aei.read_year(export(2014, ['2014;"x";DER2014-1-P;HOMBRE']), 2014)

    def test_partners_fold_into_one_reference(self):
        rows = aei.read_year(export(2014, [
            line(2014, 'RTC-2014-1798-1', entity='FUNDACIO PRIVADA ASCAMM', cif='G58546424', amount='24.495,00',
                 call='Proyectos Retos Colaboración'),
            line(2014, 'RTC-2014-1798-1', entity='NEOS SURGERY SL', cif='B65555555', amount='106.175,00',
                 call='Proyectos Retos Colaboración'),
            line(2014, 'DER2014-53816-P')]), 2014)
        awards = aei.aggregate(rows, '2026-12-11 00:00:00')
        self.assertEqual(awards, aei.aggregate(rows[::-1], '2026-12-11 00:00:00'))   # the finder's order changes by the day
        self.assertEqual([a['reference'] for a in awards], ['DER2014-53816-P', 'RTC-2014-1798-1'])
        rtc = awards[1]
        self.assertEqual(rtc['n_entities'], 2)
        self.assertEqual(rtc['amount'], 130670.0)
        self.assertEqual(rtc['entity_name'], 'NEOS SURGERY SL')   # the largest share
        self.assertEqual([e['cif'] for e in rtc['entities']], ['B65555555', 'G58546424'])
        self.assertEqual(rtc['landing_page_url'],
                         'https://www.aei.gob.es/ayudas-concedidas/buscador-ayudas-concedidas?code=RTC-2014-1798-1')

    def test_a_repeated_partner_row_counts_once_and_a_top_up_still_adds(self):
        # AEI 2014 lists 7 references twice with the same tax id, name and amount (some with another region): repeats, not
        # sums (aei-loader, 16 Dec). The same tax id at another amount is a top-up (PID2020-113537RB-I00: 59,653 + 5,259.47).
        rows = aei.read_year(export(2014, [
            line(2014, 'EEBB-I-15-09458', entity='UNIVERSIDAD X', cif='Q1', amount='3.603,00', region='Madrid', province='Madrid'),
            line(2014, 'EEBB-I-15-09458', entity='UNIVERSIDAD X', cif='Q1', amount='3.603,00', region='Andalucía', province='Sevilla'),
            line(2014, 'PID2014-1-P', entity='UNIVERSIDAD Y', cif='Q2', amount='59.653,00'),
            line(2014, 'PID2014-1-P', entity='UNIVERSIDAD Y', cif='Q2', amount='5.259,47')]), 2014)
        awards = {a['reference']: a for a in aei.aggregate(rows, 'x')}
        repeat, top_up = awards['EEBB-I-15-09458'], awards['PID2014-1-P']
        self.assertEqual((repeat['amount'], repeat['n_entities']), (3603.0, 1))
        self.assertEqual(repeat, {a['reference']: a for a in aei.aggregate(rows[::-1], 'x')}['EEBB-I-15-09458'])   # same row kept
        self.assertEqual(repeat['region'], 'Andalucía')
        self.assertEqual((top_up['amount'], top_up['n_entities']), (64912.47, 2))

    def test_partners_that_disagree_on_title_refuse(self):
        rows = aei.read_year(export(2014, [line(2014, 'RTC-2014-1-1', title='A'), line(2014, 'RTC-2014-1-1', title='B')]),
                             2014)
        with self.assertRaises(ValueError):
            aei.aggregate(rows, 'x')


class Build(unittest.TestCase):
    """build() against a fake finder: years from the select, one export per year, guards, footer."""

    def run_build(self, years, per_year, now_year=2026):
        pages = {aei.FINDER: finder_html(years)}
        for y in years:
            pages[aei.EXPORT.format(year=y)] = per_year(y)

        def fake_download(session, url, path, expected_size=None):
            if url not in pages:
                raise AssertionError(f'unexpected URL {url}')
            path.write_bytes(pages[url].encode('utf-8'))

        class FakeNow:
            @staticmethod
            def now(tz=None):
                from datetime import datetime, timezone
                return datetime(now_year, 12, 11, tzinfo=timezone.utc)

        with tempfile.TemporaryDirectory() as d, patch.object(aei, 'download', fake_download), \
                patch.object(aei, 'PAGE_DELAY', 0), patch.object(aei, 'datetime', FakeNow), \
                patch.object(aei, 'MIN_YEARS', 3), patch.object(aei, 'MIN_YEAR_ROWS', 2):
            out = aei.build(Path(d))
            table = pq.read_table(out)
            return table, json.loads(table.schema.metadata[b'openalex.funder_total'])

    def test_builds_one_row_per_reference_with_the_frozen_schema_and_footer(self):
        def per_year(y):
            lines = [line(y, f'PID{y}-00000{i}OB-I00') for i in range(3)]
            if y == 2024:
                lines += [line(y, f'RTC{y}-1-1', cif='A1'), line(y, f'RTC{y}-1-1', cif='B2')]
            return export(y, lines)
        table, footer = self.run_build([2024, 2025, 2026], per_year)
        self.assertTrue(table.schema.equals(AEI_SCHEMA, check_metadata=False))
        self.assertEqual(table.num_rows, 10)
        self.assertEqual(footer['value'], 11)
        self.assertEqual(sum(footer['folded'].values()), 1)
        self.assertEqual(footer['rows_by_call_year'], {'2024': 5, '2025': 3, '2026': 3})

    def test_a_short_settled_year_refuses_but_the_two_newest_may_be_small(self):
        # January: the newest call year (2026, 261 rows in Dec 2026) is no longer the calendar year but is still open
        table, _ = self.run_build([2023, 2024, 2025, 2026],
                                  lambda y: export(y, [] if y == 2026 else [line(y, f'PID{y}-{i}') for i in range(1 if y == 2025 else 2)]),
                                  now_year=2027)
        self.assertEqual(table.num_rows, 5)
        with self.assertRaises(ValueError):
            self.run_build([2023, 2024, 2025, 2026], lambda y: export(y, [line(y, f'PID{y}-1')]), now_year=2027)
        # a call year AEI lists before any of its grants are resolved: AEI answers the BOM alone (aei-loader, 16 Dec); a
        # header alone is harmless
        for empty in ('\ufeff', '', export(2027, []).strip()):
            table, _ = self.run_build([2024, 2025, 2026, 2027],
                                      lambda y: empty if y == 2027 else export(y, [line(y, f'PID{y}-1'), line(y, f'PID{y}-2')]),
                                      now_year=2027)
            self.assertEqual(table.num_rows, 6)
        for broken in ('<html><body>Error</body></html>', 'Service unavailable'):   # an open year's error page refuses too
            with self.assertRaises(ValueError):
                self.run_build([2024, 2025, 2026, 2027],
                               lambda y: broken if y == 2027 else export(y, [line(y, f'PID{y}-1'), line(y, f'PID{y}-2')]),
                               now_year=2027)
        with self.assertRaises(ValueError):   # a settled year answering HTML still refuses
            self.run_build([2024, 2025, 2026, 2027], lambda y: '<html></html>' if y == 2024 else export(y, [line(y, f'PID{y}-1')]),
                           now_year=2027)

    def test_html_instead_of_csv_refuses(self):
        with self.assertRaises(ValueError):
            self.run_build([2024, 2025, 2026], lambda y: '<html>Seleccione cualquier filtro</html>')

    def test_a_reference_in_two_call_years_refuses(self):
        with self.assertRaises(ValueError):
            self.run_build([2024, 2025, 2026], lambda y: export(y, [line(y, 'PID-SAME'), line(y, f'PID{y}-2')]))


class Publishes(unittest.TestCase):
    def test_main_passes_the_jobs_target_and_source(self):
        with patch.object(aei, 'run') as run:
            aei.main(target='volume')
        run.assert_called_once_with('aei_finder', aei.build, AEI_SCHEMA, 'volume', ids=('reference',), max_new=10000)


if __name__ == '__main__':
    unittest.main()
