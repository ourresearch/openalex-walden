"""What the shown record leaves empty, taken each night from the next record of the same grant (oxjob #3524).

One record supplies every field of a grant: the highest-ranked (award_source_rank.py). A funder's list at Europe PMC wins over our older copy
of the funder's website, but for some grants it has no end date, amount or summary where the copy has one. For grants shown from the sources
in config next_record, each empty field comes from the next record in the same order that has it, whichever that is, so a correction there
shows the next night. Gateway to Research is on the list too: it knows 983 grants only from papers, with no title, and BBSRC's and the MRC's
own lists hold 119 of those, most with the amount (BB/G023581/2); it never has the lead's institution, which they have for 12,889 grants. Where the shown record has a value, that value stays, with two exceptions:

  extension   the funder's own list (rank 1) ends the grant in a later year: the end date and the amount are that record's. Grants are extended
              after they were registered: 185 of Telethon's, 5 of ZonMw's, 1 each of two others (16 Dec 2026).
  misread     the funder's own list has the grant under a number a spreadsheet read as a date (award_source_rank.DATE_NUMBERS), so it can't
              be shown: its end date and amount are used all the same. NIHR keeps both up to date there; 30 of 117 amounts and 4 end dates
              differ from its Europe PMC list (16 Dec 2026).

An amount comes with its currency, a date with its year. A filled start is never after the end shown, nor a filled end before the start. A
lead's institution comes only from a record that names the same lead; a grant shown with no lead takes the next record's lead, with that
record's institution, first among the investigators unless someone of that surname is there already (oxjob #3585: 536 grants shown from
Gateway to Research, 17 Dec 2026, BB/D526745/2). Where a country is shown, the institution must bring its own: without
one it would take that country away, or stand beside the wrong one (Gateway to Research says United Kingdom for every lead, also at Cape Town).
The records are tonight's raw_observations, bound as bindings_final says: a copy that retires into the grant tonight fills it tonight, and so
does a copy under the same number, which bindings_final no longer has (observations keeps one record per number and funder).
Off unless config next_record. The same SQL runs on Spark and in DuckDB (tests).
"""
import award_source_rank
from stable_award_ids import literal


def fill(c, metadata):
    """metadata with the gaps of its next_record grants filled; the same relation when off. Field order is kept."""
    sources = c.config.get('next_record')
    if not sources:
        return metadata
    r = c.r
    first = lambda fields, when: f"min_by(struct({','.join(f'b.{f} AS {f}' for f in fields)}),b.pos) FILTER (WHERE {when})"
    fam = lambda x: f"nullif(replace(replace(lower(trim({x})),' ',''),'-',''),'')"
    surname = lambda a: fam(f"{a}.payload.lead_investigator.family_name")
    c.artifact('next_records', f"""SELECT b.stable_id,o.source_rank,row_number() OVER (PARTITION BY b.stable_id
          ORDER BY {award_source_rank.order_sql('o')},o.payload.updated_date DESC NULLS LAST,o.observation_key,o.payload.provenance,to_json(o.payload)) pos,
        o.payload.display_name,o.payload.description,o.payload.funder_scheme,o.payload.amount,o.payload.currency,
        o.payload.start_date,coalesce(o.payload.start_year,year(o.payload.start_date)) start_year,
        o.payload.end_date,coalesce(o.payload.end_year,year(o.payload.end_date)) end_year,
        CASE WHEN {surname('o')}={surname('m')} THEN o.payload.lead_investigator.affiliation END affiliation,
        CASE WHEN {surname('m')} IS NULL AND {surname('o')} IS NOT NULL THEN o.payload.lead_investigator END lead,
        {award_source_rank.misread_sql('o.payload.provenance', 'o.payload.funder_award_id')} misread
      FROM {r}bindings_final b JOIN {metadata} m ON m.stable_id=b.stable_id JOIN {r}raw_observations o ON o.observation_key=b.observation_key
      WHERE m.payload.provenance IN ({','.join(literal(s) for s in sources)}) AND o.is_direct AND o.payload.provenance<>m.payload.provenance""")
    latest = lambda when: f"max_by(struct(b.end_date AS end_date,b.end_year AS end_year,b.amount AS amount,b.currency AS currency),struct(b.end_date,-b.pos)) FILTER (WHERE {when} AND b.end_date IS NOT NULL)"
    one = lambda f: f"min_by(b.{f},b.pos) FILTER (WHERE trim(b.{f})<>'') {f}"
    c.artifact('next_record_values', f"""SELECT b.stable_id,{one('display_name')},{one('description')},{one('funder_scheme')},
        {first(('amount', 'currency'), 'b.amount IS NOT NULL')} money,{first(('start_date', 'start_year'), 'b.start_year IS NOT NULL')} starts,
        {first(('end_date', 'end_year'), 'b.end_year IS NOT NULL')} ends,min_by(b.affiliation,b.pos) FILTER (WHERE trim(b.affiliation.name)<>'') affiliation,
        min_by(b.lead,b.pos) FILTER (WHERE b.lead IS NOT NULL) lead,
        {latest('b.source_rank=1')} last_end,{latest('b.misread')} misread
      FROM {r}next_records b GROUP BY b.stable_id""")
    m = 'm.payload'
    start = lambda f: f"CASE WHEN x.fills_start THEN x.starts.{f} ELSE x.shown.{f} END"
    after_start = lambda e: f"{e}.end_year>=coalesce({start('start_year')},{e}.end_year) AND NOT coalesce({e}.end_date<{start('start_date')},false)"
    c.artifact('next_record_fills', f"""SELECT x.*,x.no_end AND {after_start('x.ends')} fills_end,x.misread.end_date IS NOT NULL AND {after_start('x.misread')} from_misread
      FROM (SELECT v.*,struct({m}.start_date AS start_date,coalesce({m}.start_year,year({m}.start_date)) AS start_year) shown,{m}.end_date IS NULL AND {m}.end_year IS NULL AND v.ends.end_year IS NOT NULL no_end,
          coalesce({m}.start_date IS NULL AND {m}.start_year IS NULL AND v.starts.start_year<=coalesce({m}.end_year,v.starts.start_year)
            AND NOT coalesce(v.starts.start_date>{m}.end_date,false),false) fills_start,
          coalesce(v.last_end.end_year>{m}.end_year,false) ends_later,
          v.lead IS NOT NULL AND (v.lead.affiliation.country IS NOT NULL OR {m}.lead_investigator.affiliation.country IS NULL) fills_lead
        FROM {r}next_record_values v JOIN {metadata} m ON m.stable_id=v.stable_id) x""")
    for name in ('fills_start', 'fills_end', 'ends_later', 'from_misread', 'fills_lead'):
        c.count('next_record_' + name, f"(SELECT 1 x FROM {r}next_record_fills WHERE {name}) x")
    end = lambda f: f"CASE WHEN v.from_misread THEN v.misread.{f} WHEN v.ends_later THEN v.last_end.{f} WHEN v.fills_end THEN v.ends.{f} ELSE {m}.{f} END"
    money = lambda f: f"CASE WHEN v.from_misread AND v.misread.amount IS NOT NULL THEN v.misread.{f} WHEN v.ends_later AND v.last_end.amount IS NOT NULL THEN v.last_end.{f} WHEN {m}.amount IS NULL THEN v.money.{f} ELSE {m}.{f} END"
    no_place = f"{m}.lead_investigator.family_name IS NOT NULL AND {m}.lead_investigator.affiliation.name IS NULL AND v.affiliation.name IS NOT NULL" \
               f" AND (v.affiliation.country IS NOT NULL OR {m}.lead_investigator.affiliation.country IS NULL)"
    lead = ("struct(" + ",".join(f"{m}.lead_investigator.{f} AS {f}" for f in ('given_name', 'family_name', 'orcid', 'role_start')) + ",v.affiliation AS affiliation)")
    new = {'display_name': f"coalesce({m}.display_name,v.display_name)", 'description': f"coalesce({m}.description,v.description)",
           'funder_scheme': f"coalesce({m}.funder_scheme,v.funder_scheme)",
           'amount': money('amount'), 'currency': money('currency'),
           'start_date': f"CASE WHEN v.fills_start THEN v.starts.start_date ELSE {m}.start_date END",
           'start_year': f"CASE WHEN v.fills_start THEN v.starts.start_year ELSE {m}.start_year END",
           'end_date': end('end_date'), 'end_year': end('end_year'),
           'lead_investigator': f"CASE WHEN v.fills_lead THEN v.lead WHEN {no_place} THEN {lead} ELSE {m}.lead_investigator END",
           'investigators': f"CASE WHEN v.fills_lead THEN CASE WHEN size(filter(coalesce({m}.investigators,array()),p -> {fam('p.family_name')}={fam('v.lead.family_name')}))>0"
                            f" THEN {m}.investigators ELSE concat(array(v.lead),coalesce({m}.investigators,array())) END"
                            f" WHEN {no_place} AND size({m}.investigators)>0 THEN concat(array({lead}),slice({m}.investigators,2,size({m}.investigators))) ELSE {m}.investigators END"}
    fields = c.spark.table(metadata).schema['payload'].dataType.fieldNames()
    cols = ",".join(f"{new.get(f, f'{m}.`{f}`')} AS `{f}`" for f in fields)
    return c.artifact('award_metadata_next_record', f"""SELECT m.* EXCEPT(payload),CASE WHEN v.stable_id IS NULL THEN m.payload ELSE struct({cols}) END payload
      FROM {metadata} m LEFT JOIN {r}next_record_fills v ON v.stable_id=m.stable_id""")
