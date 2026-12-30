"""Offline checks for the KAKEN API fetcher (moved from openalex-ingest's test_fetch2_awards.py, oxjob #2014)."""
import sys
from pathlib import Path as _Path

sys.path.insert(0, str(_Path(__file__).resolve().parents[1] / "lib"))
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch, MagicMock

import pyarrow.parquet as pq

import award_fetch
import kaken_awards as kaken
from award_schemas import KAKEN_SCHEMA

API = kaken.API_URL


class KakenTests(unittest.TestCase):
    def test_missing_kaken_key_precedes_network(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(kaken,'http_session') as http, \
                tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError,'KAKEN_APPID'):
                kaken.build(Path(tmp))
            http.assert_not_called()
            self.assertEqual(list(Path(tmp).iterdir()),[])

    def test_kaken_page_and_frozen_contract(self):
        xml='''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="26H00001">
<summary xml:lang="ja"><title>日本語</title><periodOfAward><startFiscalYear>2026</startFiscalYear></periodOfAward>
<overallAwardAmount><totalCost>100000</totalCost><directCost>90000</directCost></overallAwardAmount>
<member role="principal_investigator" researcherNumber="50287950"><personalName><familyName>Test</familyName><givenName>A</givenName></personalName></member>
<member role="co_investigator_buntan" researcherNumber="80304020"><personalName><familyName>Second</familyName><givenName>B</givenName></personalName></member></summary>
<summary xml:lang="en"><title>Research title</title><category>Grant-in-Aid</category></summary>
</grantAward></results>'''
        def download(session,url,path):path.write_text(xml)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,{'KAKEN_APPID':'test'}), \
                patch.object(kaken,'download',download),patch.object(kaken.time,'sleep'), \
                patch.object(kaken,'FIRST_FISCAL_YEAR',datetime.utcnow().year):
            out=kaken.build(Path(tmp));t=pq.read_table(out)
            self.assertEqual(t.schema,KAKEN_SCHEMA)
            self.assertEqual(t['title'].to_pylist(),['Research title'])
            self.assertEqual(t['pi_nrid'].to_pylist(),['1000050287950'])
            self.assertEqual(t['start_date'].to_pylist(),['2026-04-01'])
            self.assertEqual(t['amount'].to_pylist(),[100000.0])
            self.assertEqual(t['landing_page_url'].to_pylist(),['https://kaken.nii.ac.jp/en/grant/KAKENHI-PROJECT-26H00001/'])
            self.assertNotIn('amount_direct',t.column_names)
            total=json.loads(pq.read_metadata(out).metadata[b'openalex.funder_total'])   # what the gate reads
            self.assertEqual((total['value'],total['by_year'],total['excluded']),(1,{str(datetime.utcnow().year):1},{'projects repeated across start fiscal years':0}))
            # every member, in KAKEN's order, for walden's kaken.sql (co-investigators -> investigators)
            members=json.loads(t['members_json'][0].as_py())
            self.assertEqual([(m['role'],m['family_name'],m['researcher_number']) for m in members],
                             [('principal_investigator','Test','50287950'),('co_investigator_buntan','Second','80304020')])
            self.assertFalse((Path(tmp)/'page.xml').exists())
            p=Path(tmp)/'invalid.xml';p.write_text(xml.replace('totalResults="1"','totalResults="2"'))
            # A short page cannot silently become a partial full harvest.
            def short(session,url,path):path.write_bytes(p.read_bytes())
            with patch.object(kaken,'download',short),self.assertRaisesRegex(ValueError,'truncated'):
                kaken.build(Path(tmp))

    def test_kaken_products_keep_authors_volume_pages_and_typed_doi(self):
        # oxjob #2632: the fields a work record or a volume+page match needs, all strings (walden parses
        # products_json as array<map<string,string>>); existing keys unchanged
        xml='''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="22590893">
<summary xml:lang="en"><title>Research title</title></summary>
<productList>
<product id="PRODUCT-1" type="journal_article" sequence="1" reviewed="true"><parent id="22590893seika"/>
<doi originalValue="DOI:10.1002/art.30183">10.1002/art.30183</doi><author>Tada Y, Kondo S, 他5名</author>
<title>Interferon regulatory factor 5</title><journalTitle>Arthritis Rheum</journalTitle><volume>63</volume><issue>3</issue>
<pages originalValue="738-748">738-748</pages><year originalValue="2011">2011</year></product>
<product id="PRODUCT-2" type="journal_article" sequence="2"><parent id="225908932010jisseki"/><parent id="225908932011jisseki"/>
<doi originalValue="doi: 10.1016/j.example.2011.01.001" authenticated="false"/><author>Tada Y</author>
<title>A second paper</title><year>2011</year><description>「研究成果報告書概要(欧文)」より</description></product>
<product id="PRODUCT-3" type="book" sequence="3"><doi originalValue="なし" authenticated="false"/><author>Editor A</author>
<title>A book</title><publisher>Publisher P</publisher><isbn>9784000000000</isbn><totalPages originalValue="105">105</totalPages><year>2012</year></product>
</productList></grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'page.xml';p.write_text(xml)
            total,rows=kaken.parse_page(p)
        prods=json.loads(rows[0]['products_json'])
        self.assertTrue(all(isinstance(v,str) for x in prods for v in x.values()))
        a,b,c=prods
        self.assertEqual((a['doi'],a['authors'],a['volume'],a['issue'],a['pages'],a['report'],a['product_id']),
                         ('10.1002/art.30183','Tada Y, Kondo S, 他5名','63','3','738-748','22590893seika','PRODUCT-1'))
        self.assertNotIn('doi_original',a)                       # only when KAKEN left <doi> empty
        self.assertNotIn('doi',b)                                # doi keeps its meaning: KAKEN's normalised value
        self.assertEqual(b['doi_original'],'doi: 10.1016/j.example.2011.01.001')
        self.assertEqual(b['report'],'225908932010jisseki,225908932011jisseki')
        self.assertEqual(b['description'],'「研究成果報告書概要(欧文)」より')
        self.assertNotIn('doi_original',c)                       # なし is not a DOI
        self.assertEqual((c['publisher'],c['isbn'],c['total_pages']),('Publisher P','9784000000000','105'))
        self.assertEqual(set(a)-{'product_id','report','authors','volume','issue','pages','total_pages','publisher','isbn',
                                 'language','date','description','doi_original'},
                         {'type','title','year','doi','journal_title','reviewed'})

    def test_kaken_products_keep_other_language_values_and_every_identifier(self):
        # the follow-up to #2632: title/author/journalTitle/publisher repeat with xml:lang, and doi/pmid/isbn repeat (KAKEN XML
        # definition). The picked value keeps its key; the rest go to *_other / *_all as JSON strings, only when there is any.
        xml='''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="23000001">
<summary xml:lang="en"><title>Research title</title></summary>
<productList>
<product id="P-1" type="journal_article" sequence="1">
<title xml:lang="ja">日本語の題名</title><title xml:lang="en">English title</title>
<author xml:lang="ja">山田 太郎</author><author xml:lang="en">Yamada T</author>
<journalTitle xml:lang="ja">日本語誌</journalTitle><journalTitle xml:lang="en">Jpn J Ex</journalTitle>
<doi>10.1000/one</doi><doi>10.1000/two</doi><pmid>111</pmid><pmid>222</pmid><year>2012</year></product>
<product id="P-2" type="journal_article" sequence="2"><title>Only one title</title><author>Suzuki H</author>
<doi>10.1000/three</doi><year>2013</year></product>
</productList></grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'page.xml';p.write_text(xml,encoding='utf-8')
            total,rows=kaken.parse_page(p)
        a,b=json.loads(rows[0]['products_json'])
        self.assertTrue(all(isinstance(v,str) for x in (a,b) for v in x.values()))   # still array<map<string,string>>
        self.assertEqual((a['title'],a['authors'],a['journal_title'],a['doi'],a['pmid']),
                         ('English title','Yamada T','Jpn J Ex','10.1000/one','111'))   # picked values unchanged
        self.assertEqual(json.loads(a['title_other']),[{'lang':'ja','text':'日本語の題名'}])
        self.assertEqual(json.loads(a['authors_other']),[{'lang':'ja','text':'山田 太郎'}])
        self.assertEqual(json.loads(a['journal_title_other']),[{'lang':'ja','text':'日本語誌'}])
        self.assertEqual(json.loads(a['doi_all']),['10.1000/one','10.1000/two'])
        self.assertEqual(json.loads(a['pmid_all']),['111','222'])
        self.assertEqual(a['product_id'],'P-1')
        new={'title_other','authors_other','journal_title_other','publisher_other','doi_all','pmid_all','isbn_all','issn_all','naid_all'}
        self.assertFalse(new & set(b))   # one value each: no new keys, so the object only grows where KAKEN has more

    def test_kaken_appid_never_reaches_a_log_record(self):
        secret='appid-'+os.urandom(8).hex()
        import logging
        with self.assertLogs('urllib3.connectionpool','WARNING') as logs:
            logging.getLogger('urllib3.connectionpool').warning("Retrying (%r) after connection broken by '%r': %s",
                'Retry(total=3)','err',f'/opensearch/?appid={secret}&format=xml&s1=2026')
        self.assertNotIn(secret,''.join(logs.output))
        self.assertIn('appid=***',''.join(logs.output))

    def test_kaken_publishes_to_its_own_prefix(self):
        # awards/kaken/ holds the page scrape walden reads; the API fetch lands beside it until walden's row moves
        with patch.object(kaken,'run') as run:
            kaken.main()
        self.assertEqual(run.call_args[0][0],'kaken_api')
        self.assertEqual(award_fetch.destination('kaken_api',datetime(2026,11,16))[1],'awards/kaken_api/2026-11-16.parquet')

    def test_equal_text_in_two_languages_keeps_each_language_tag(self):
        # the 15 Dec outside review: _lang_others skipped the first element with the picked text, so a title equal in
        # ja and en dropped the ja element and tagged the kept one en. It now skips the picked element itself.
        xml='''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="23000002">
<summary xml:lang="en"><title>Research title</title></summary>
<productList><product id="P-1" type="journal_article" sequence="1">
<title xml:lang="ja">Same Title</title><title xml:lang="en">Same Title</title><year>2012</year></product>
</productList></grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'page.xml';p.write_text(xml,encoding='utf-8')
            total,rows=kaken.parse_page(p)
        a,=json.loads(rows[0]['products_json'])
        self.assertEqual(a['title'],'Same Title')
        self.assertEqual(json.loads(a['title_other']),[{'lang':'ja','text':'Same Title'}])

    def test_doi_original_takes_the_first_doi_looking_value(self):
        # the 15 Dec outside review: a "なし" before a real value hid the real one
        xml='''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="23000003">
<summary xml:lang="en"><title>Research title</title></summary>
<productList><product id="P-1" type="journal_article" sequence="1"><title>T</title>
<doi originalValue="なし" authenticated="false"/><doi originalValue="DOI: 10.1234/abc" authenticated="false"/><year>2012</year></product>
</productList></grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'page.xml';p.write_text(xml,encoding='utf-8')
            total,rows=kaken.parse_page(p)
        a,=json.loads(rows[0]['products_json'])
        self.assertEqual(a['doi_original'],'DOI: 10.1234/abc')

    def test_in_a_databricks_job_the_appid_comes_from_the_secret(self):
        secrets=MagicMock(); secrets.get.return_value=' from-the-secret '
        runtime=types.ModuleType('databricks.sdk.runtime'); runtime.dbutils=MagicMock(secrets=secrets)
        with patch.dict(os.environ,{'DATABRICKS_RUNTIME_VERSION':'client.4'},clear=True), \
                patch.dict(sys.modules,{'databricks.sdk.runtime':runtime}):
            self.assertEqual(kaken.get_appid(),'from-the-secret')
        secrets.get.assert_called_once_with('openalex','kaken-appid')
        with patch.dict(os.environ,{'KAKEN_APPID':'from-env','DATABRICKS_RUNTIME_VERSION':'client.4'},clear=True):
            self.assertEqual(kaken.get_appid(),'from-env')   # a hand run's variable wins, and the secret isn't read


    def test_main_passes_the_jobs_target_and_its_ceiling(self):
        with patch.object(kaken, 'run') as run:
            kaken.main(target='volume')
        run.assert_called_once_with('kaken_api', kaken.build, KAKEN_SCHEMA, 'volume', ids=('project_id',), max_new=37000)

    def test_a_repeated_last_page_is_refused(self):
        # Codex 16 Dec: 4 advertised, pages [A,B] then [A,B] reached the count before the repeat check and published 2
        def grant(n):
            return f'<grantAward awardNumber="{n}"><summary xml:lang="en"><title>T{n}</title></summary></grantAward>'
        page = f'<?xml version="1.0"?><results totalResults="4">{grant("26H00001")}{grant("26H00002")}</results>'
        def download(session, url, path): path.write_text(page)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {'KAKEN_APPID': 'test'}), \
                patch.object(kaken, 'download', download), patch.object(kaken.time, 'sleep'), \
                patch.object(kaken, 'ROWS_PER_REQUEST', 2), patch.object(kaken, 'FIRST_FISCAL_YEAR', datetime.now().year):
            with self.assertRaisesRegex(ValueError, 'repeats projects of this year'):
                kaken.build(Path(tmp))

    def test_a_fiscal_year_ends_in_march_of_the_next_year(self):
        xml = '''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="25K00001">
<summary xml:lang="ja"><title>T</title><periodOfAward><startFiscalYear>2025</startFiscalYear><endFiscalYear>2025</endFiscalYear></periodOfAward></summary>
</grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'page.xml'; p.write_text(xml, encoding='utf-8')
            total, rows = kaken.parse_page(p)
        self.assertEqual((rows[0]['start_date'], rows[0]['end_date']), ('2025-04-01', '2026-03-31'))

    def test_an_empty_first_identifier_does_not_hide_the_real_one(self):
        xml = '''<?xml version="1.0"?><results totalResults="1"><grantAward awardNumber="23000004">
<summary xml:lang="en"><title>Research title</title></summary>
<productList><product id="P-1" type="journal_article" sequence="1"><title>T</title>
<doi authenticated="false"></doi><doi authenticated="true">10.1234/real</doi><year>2012</year></product>
</productList></grantAward></results>'''
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'page.xml'; p.write_text(xml, encoding='utf-8')
            total, rows = kaken.parse_page(p)
        a, = json.loads(rows[0]['products_json'])
        self.assertEqual((a['doi'], a['doi_authenticated']), ('10.1234/real', 'true'))

    def test_urllib3_connection_warnings_are_redacted(self):
        # Codex 16 Dec: a malformed response header makes urllib3.connection log the request URL, appid included
        with self.assertLogs('urllib3.connection', level='WARNING') as logs:
            logging.getLogger('urllib3.connection').warning('Failed to parse headers (url=%s): x', API + '?appid=SECRET&s1=2026')
        self.assertNotIn('SECRET', '\n'.join(logs.output))

if __name__ == '__main__':
    unittest.main()
