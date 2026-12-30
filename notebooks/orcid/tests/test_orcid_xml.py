"""Offline tests for the ORCID record parser (notebooks/orcid/orcid_xml.py, oxjob #3536)."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import orcid_xml as ox

NS = ('xmlns:record="http://www.orcid.org/ns/record" xmlns:common="http://www.orcid.org/ns/common" '
      'xmlns:person="http://www.orcid.org/ns/person" xmlns:personal-details="http://www.orcid.org/ns/personal-details" '
      'xmlns:history="http://www.orcid.org/ns/history" xmlns:activities="http://www.orcid.org/ns/activities" '
      'xmlns:employment="http://www.orcid.org/ns/employment" xmlns:work="http://www.orcid.org/ns/work" '
      'xmlns:peer-review="http://www.orcid.org/ns/peer-review" xmlns:error="http://www.orcid.org/ns/error" '
      'xmlns:keyword="http://www.orcid.org/ns/keyword" xmlns:other-name="http://www.orcid.org/ns/other-name"')

RECORD = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<record:record path="/0000-0002-1825-0097" {NS}>
  <history:history>
    <history:creation-method>DIRECT</history:creation-method>
    <history:submission-date>2012-10-16T16:05:15.666Z</history:submission-date>
    <common:last-modified-date>2026-12-10T04:34:44.677Z</common:last-modified-date>
    <history:claimed>true</history:claimed>
    <history:verified-email>true</history:verified-email>
  </history:history>
  <person:person>
    <person:name visibility="public">
      <personal-details:given-names>Josiah</personal-details:given-names>
      <personal-details:family-name>Carberry</personal-details:family-name>
    </person:name>
    <other-name:other-names><other-name:other-name put-code="1"><other-name:content>J. S. Carberry</other-name:content></other-name:other-name></other-name:other-names>
    <keyword:keywords><keyword:keyword put-code="2"><keyword:content>psychoceramics</keyword:content></keyword:keyword></keyword:keywords>
  </person:person>
  <activities:activities-summary>
    <activities:employments>
      <activities:affiliation-group>
        <employment:employment-summary put-code="3">
          <common:source><common:source-orcid><common:path>0000-0002-1825-0097</common:path></common:source-orcid>
            <common:source-name>Josiah Carberry</common:source-name></common:source>
          <common:department-name>Psychoceramics</common:department-name>
          <common:start-date><common:year>1979</common:year><common:month>09</common:month></common:start-date>
          <common:organization><common:name>Wesleyan University</common:name>
            <common:address><common:city>Middletown</common:city><common:country>US</common:country></common:address>
            <common:disambiguated-organization>
              <common:disambiguated-organization-identifier>https://ror.org/05h7xva58</common:disambiguated-organization-identifier>
              <common:disambiguation-source>ROR</common:disambiguation-source>
            </common:disambiguated-organization></common:organization>
        </employment:employment-summary>
      </activities:affiliation-group>
    </activities:employments>
    <activities:works>
      <activities:group>
        <work:work-summary put-code="4" display-index="1">
          <common:source><common:source-client-id><common:path>0000-0002-3054-1567</common:path></common:source-client-id>
            <common:source-name>Crossref</common:source-name></common:source>
          <work:title><common:title>The effect of the mind</common:title></work:title>
          <common:external-ids><common:external-id><common:external-id-type>doi</common:external-id-type>
            <common:external-id-value>https://doi.org/10.5555/12345678</common:external-id-value>
            <common:external-id-relationship>self</common:external-id-relationship></common:external-id></common:external-ids>
          <work:type>journal-article</work:type>
          <common:publication-date><common:year>2008</common:year></common:publication-date>
          <work:journal-title>Journal of Psychoceramics</work:journal-title>
        </work:work-summary>
      </activities:group>
    </activities:works>
    <activities:peer-reviews><activities:group><activities:peer-review-group><peer-review:peer-review-summary put-code="5">
      <peer-review:reviewer-role>reviewer</peer-review:reviewer-role>
      <peer-review:review-type>review</peer-review:review-type>
      <peer-review:completion-date><common:year>2020</common:year></peer-review:completion-date>
      <peer-review:convening-organization><common:name>Brown University</common:name></peer-review:convening-organization>
    </peer-review:peer-review-summary></activities:peer-review-group></activities:group></activities:peer-reviews>
  </activities:activities-summary>
</record:record>"""

DEPRECATED = f"""<error:error {NS}><error:response-code>301</error:response-code>
<error:developer-message>301 Moved Permanently: This account is deprecated. Please refer to account: https://orcid.org/0009-0008-7573-5323. ORCID https://orcid.org/0009-0002-7489-1988</error:developer-message>
<error:user-message>This account is deprecated. Please refer to account: https://orcid.org/0009-0008-7573-5323.</error:user-message>
<error:error-code>9007</error:error-code></error:error>"""

LOCKED = f"""<error:error {NS}><error:response-code>409</error:response-code>
<error:developer-message>409 Conflict: The ORCID record is locked and cannot be edited.</error:developer-message>
<error:error-code>9018</error:error-code></error:error>"""


def test_record_fields():
    r = ox.parse("0000-0002-1825-0097", RECORD)
    assert r["status"] == "active" and r["claimed"] is True and r["verified_email"] is True
    assert (r["given_names"], r["family_name"]) == ("Josiah", "Carberry")
    assert r["other_names"] == ["J. S. Carberry"] and r["keywords"] == ["psychoceramics"]
    assert str(r["last_modified_date"]) == "2026-12-10 04:34:44.677000"


def test_affiliation():
    (a,) = ox.parse("0000-0002-1825-0097", RECORD)["affiliations"]
    assert a["section"] == "employment" and a["org_name"] == "Wesleyan University"
    assert (a["org_id"], a["org_id_type"], a["country"]) == ("https://ror.org/05h7xva58", "ROR", "US")
    assert a["start_date"] == "1979-09" and a["end_date"] is None and a["put_code"] == 3
    assert a["source"]["orcid"] == "0000-0002-1825-0097"


def test_work_doi_and_source():
    (w,) = ox.parse("0000-0002-1825-0097", RECORD)["works"]
    assert w["doi"] == "10.5555/12345678" and w["publication_date"] == "2008" and w["group_index"] == 0
    assert w["source"]["name"] == "Crossref" and w["source"]["client_id"] == "0000-0002-3054-1567"


def test_peer_review_convening_org():
    (p,) = ox.parse("0000-0002-1825-0097", RECORD)["peer_reviews"]
    assert p["org_name"] == "Brown University" and p["completion_date"] == "2020"


def test_error_notices():
    d = ox.parse("0009-0002-7489-1988", DEPRECATED)
    assert d["status"] == "deprecated" and d["deprecated_to"] == "0009-0008-7573-5323" and d["works"] == []
    assert ox.parse("0000-0000-0000-0001", LOCKED)["status"] == "locked"


def test_unreadable_never_raises():
    assert ox.parse("0000-0000-0000-0002", "<record:record")["status"] == "unreadable"


def test_rows_have_every_field():
    for xml in (RECORD, DEPRECATED, LOCKED):
        assert set(ox.parse("0000-0002-1825-0097", xml)) == set(ox.FIELDS)
