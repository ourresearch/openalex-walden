"""Parquet contracts of the award fetchers in this folder, as the Awards job reads them (moved from openalex-ingest
award_schemas.py, measured from production on 2026-10-09: read-only footers). One schema per fetcher moved here."""
import pyarrow as pa

NIH_SCHEMA = pa.schema([
    ('application_id', pa.string()),
    ('activity', pa.string()),
    ('administering_ic', pa.string()),
    ('application_type', pa.string()),
    ('arra_funded', pa.string()),
    ('award_notice_date', pa.string()),
    ('budget_start', pa.string()),
    ('budget_end', pa.string()),
    ('cfda_code', pa.string()),
    ('core_project_num', pa.string()),
    ('ed_inst_type', pa.string()),
    ('foa_number', pa.string()),
    ('full_project_num', pa.string()),
    ('subproject_id', pa.string()),
    ('funding_ics', pa.string()),
    ('fy', pa.int64()),
    ('ic_name', pa.string()),
    ('nih_spending_cats', pa.string()),
    ('org_city', pa.string()),
    ('org_country', pa.string()),
    ('org_dept', pa.string()),
    ('org_district', pa.string()),
    ('org_duns', pa.string()),
    ('org_fips', pa.string()),
    ('org_name', pa.string()),
    ('org_state', pa.string()),
    ('org_zipcode', pa.string()),
    ('phr', pa.string()),
    ('pi_ids', pa.string()),
    ('pi_names', pa.string()),
    ('program_officer_name', pa.string()),
    ('project_start', pa.string()),
    ('project_end', pa.string()),
    ('project_terms', pa.string()),
    ('project_title', pa.string()),
    ('serial_number', pa.string()),
    ('study_section', pa.string()),
    ('study_section_name', pa.string()),
    ('suffix', pa.string()),
    ('support_year', pa.string()),
    ('total_cost', pa.string()),
    ('total_cost_sub_project', pa.string()),
    ('opportunity_number', pa.string()),
    ('funding_mechanism', pa.string()),
    ('org_ipf_code', pa.string()),
    ('direct_cost_amt', pa.string()),
    ('indirect_cost_amt', pa.string()),
    ('assistance_listing_number', pa.string()),
])

# AEI's awarded-grants finder (aei_awards.py): one row per AEI reference; a collaborative project's partners in `entities`.
AEI_ENTITY = pa.struct([
    ('cif', pa.string()),
    ('name', pa.string()),
    ('region', pa.string()),
    ('province', pa.string()),
    ('amount', pa.float64()),
])

AEI_SCHEMA = pa.schema([
    ('reference', pa.string()),
    ('call_year', pa.string()),
    ('call', pa.string()),
    ('area', pa.string()),
    ('subarea', pa.string()),
    ('title', pa.string()),
    ('summary', pa.string()),
    ('entity_cif', pa.string()),
    ('entity_name', pa.string()),
    ('region', pa.string()),
    ('province', pa.string()),
    ('amount', pa.float64()),
    ('currency', pa.string()),
    ('entities', pa.list_(AEI_ENTITY)),
    ('n_entities', pa.int64()),
    ('landing_page_url', pa.string()),
    ('ingested_at', pa.string()),
])

# Research Council of Norway, Prosjektbanken FORISS (rcn_awards.py): the saved laptop file's 28 columns
# (s3://openalex-ingest/awards/research_council_norway/research_council_norway_projects.parquet, 2026-06-04, read-only
# footer), in its (alphabetical) order, all string.
RCN_SCHEMA = pa.schema([(name, pa.string()) for name in (
    'currency', 'current_activity_code', 'current_activity_json', 'current_activity_year', 'disciplines_json',
    'display_name', 'downloaded_at', 'end_date', 'end_year', 'funder_award_id', 'geographies_json', 'landing_page_url',
    'lead_family_name', 'lead_given_name', 'lead_name', 'organizations_json', 'pop_sci_description',
    'primary_organization', 'project_id', 'project_summary', 'source', 'source_list_url', 'source_record_id',
    'start_date', 'start_year', 'teaser', 'total_funding', 'years_active_json')])

# Illinois Campus Research Board (uiuc_research_board_awards.py): every field of the Research Board API's award list as
# published (LogID ... FinalReport), then where and when it was read; all strings.
UIUC_RESEARCH_BOARD_SCHEMA = pa.schema([(name, pa.string()) for name in (
    'log_id', 'fiscal_year', 'pi', 'title', 'awarded_beckman', 'sub_committee', 'college', 'department', 'abstract',
    'final_report', 'source_url', 'downloaded_at')])

KAKEN_SCHEMA = pa.schema([
    ('project_id', pa.string()),
    ('title', pa.string()),
    ('abstract', pa.string()),
    ('category', pa.string()),
    ('start_date', pa.string()),
    ('end_date', pa.string()),
    ('amount', pa.float64()),
    ('currency', pa.string()),
    ('pi_given_name', pa.string()),
    ('pi_family_name', pa.string()),
    ('pi_affiliation', pa.string()),
    ('pi_nrid', pa.string()),
    ('institution', pa.string()),
    ('keywords', pa.string()),
    ('products_json', pa.string()),
    ('landing_page_url', pa.string()),
    ('ingested_at', pa.string()),
    # every project member (role, names, researcher number, affiliation) as JSON; walden's kaken.sql maps the co-investigators
    ('members_json', pa.string()),
])
