"""Identifier extraction for the repo ingest streams (Repo.py + RepoBackfill.py).

Extracted from both notebooks (oxjob #881): the two copies had drifted -- RepoBackfill's was
missing the pmid/pmcid patterns entirely -- which is the same disease the type vocabulary had.
One copy, imported by both. RepoBackfill therefore GAINS pmid/pmcid extraction on its next run.

Carries the oxjob #880 P3 fix: DOIs carried in the OAI identifier itself (native_id
"doi:10....") are now read, namespace doi, relationship self. See the inline comment for why
this is not the rule that was reverted on 2025-04-23.
"""

import re

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# oxjob #2514: a deposit that breaks a DOI with whitespace ("https://doi.org/10.1371/journal. pone.0226553" in a citation
# line, "10.21831/jig cope.v20i1.10793") leaves the pattern a stub whose suffix holds no digit. Taken as the record's DOI,
# 10.1371/journal gave 892 records from 216 repositories one merge key and pooled them onto W4392145873. A stub cut at
# whitespace is not taken: the record keys on its next DOI or its title. Rejoining the pieces finds the real DOI too
# rarely outside PLOS (measured 25 Nov 2026, #2514), and a digitless DOI that stands alone is left as it was: real ones
# exist (GBIF downloads, herbarium specimens).
DOI_CUT_STUB = re.compile(r"^10\.\d{4,9}/[^\d]+$")
DOI_CUT_AFTER = re.compile(r"^\.?\s+\S")


def _cut_stub(doi, rest):
    """True when the matched DOI has no digit in its suffix and the deposit's text goes on after whitespace."""
    return bool(DOI_CUT_STUB.match(doi)) and bool(DOI_CUT_AFTER.match(rest))


id_struct_type = StructType([
    StructField("id", StringType(), True),
    StructField("namespace", StringType(), True),
    StructField("relationship", StringType(), True)
])

def extract_ids(identifiers, native_id):
   try:
       # A record with NO dc:identifier must still yield its native_id (pmh) and, since oxjob
       # #880 P3, any DOI carried in the OAI identifier itself. The old `return []` here is why
       # Open MIND records published ids: [] -- they carry no dc:identifier, so extract_ids
       # exited before the native_id handling and #880's evidence showed empty ids arrays.
       if identifiers is None:
           identifiers = []
       if not isinstance(identifiers, list):
           identifiers = [identifiers]
       if native_id is None:
           native_id = ""
           
       patterns = {
           'arxiv': (r"https?://arxiv\.org/abs/([0-9]{4}\.[0-9]{4,5}|[a-z\-]+/\d+)", 1),
           'arxiv_native': (r"oai:arXiv\.org:([^/\s]+/\d+|\d+\.\d+)", 1),
           'doi': (r"\b10\.\d{4,9}/\S+\b", 0),
           'issn': (r"\b\d{4}-\d{3}[0-9X]\b", 0),
           'hal': (r"\bhal-\d+\b", 0),
           'handle': (r"https?://hdl\.handle\.net/([^/\s]+/[^/\s]+)", 1),
           # oxjob #2112: NCBI moved PubMed and PMC to their own hosts (pubmed.ncbi.nlm.nih.gov/<pmid>/,
           # pmc.ncbi.nlm.nih.gov/articles/PMC<n>/); PMC's OAI endpoint lists only those forms since 8 Dec 2025, so
           # 1,193,313 PMC records got neither id and Repo.py never built their PMC URL. Both forms are read.
           'pmid': (r"(?:/pubmed/|pubmed\.ncbi\.nlm\.nih\.gov/)(\d+)", 1),
           'pmcid': (r"(?:/pmc/articles/|pmc\.ncbi\.nlm\.nih\.gov/articles/)(PMC\d+)", 1),
           # oxjob #2925: HAL lists a record's other ids as "ARXIV: 2403.11564", "PUBMED: 32138274" and
           # "PUBMEDCENTRAL: PMC7146278" (its oai_dc; HalTei.py writes the TEI's the same way). None of the URL patterns
           # read them, so HAL records matched by DOI or title only: on 8 Dec 2,683 live HAL-only works duplicated the
           # arXiv paper their own HAL record names. Anchored on HAL's prefix; a PMID is at most 9 digits (HAL's pubmed
           # field sometimes holds a 15-digit WoS id) and arXiv's 'submit/' numbers are not paper ids.
           'arxiv_hal': (r"^ARXIV:\s*(?:(?i:arxiv):)?((?!submit/)[A-Za-z][A-Za-z.\-]*/\d{7}|\d{4}\.\d{4,5})(?:v\d+)?\s*$", 1),
           'pmid_hal': (r"^PUBMED:\s*(\d{1,9})\s*$", 1),
           'pmcid_hal': (r"^PUBMEDCENTRAL:\s*(PMC\d+)\s*$", 1)
       }
       
       results = []
       arxiv_id_from_native = None
       
       # extract arxiv ID from native_id and normalize it
       try:
           if isinstance(native_id, str):
               match = re.search(patterns['arxiv_native'][0], native_id)
               if match:
                   arxiv_id_from_native = match.group(1)
       except Exception:
           pass
       
       # process each identifier
       for identifier in identifiers:
           if not identifier or not isinstance(identifier, str):
               continue
               
           try:
               for namespace, (pattern, group) in patterns.items():
                   match = re.search(pattern, identifier)
                   if match:
                       try:
                           relationship = None
                           
                           if namespace.startswith('arxiv'):
                               raw = match.group(group)
                               if namespace == 'arxiv_hal':
                                   # arXiv's own old-style ids carry no subject class: cs.AI/0003018 is cs/0003018
                                   raw = re.sub(r"^([a-z\-]+)\.[a-z]{2}/", r"\1/", raw.lower())
                               id_value = "arXiv:" + raw  # prepend arXiv:
                               
                               # check if this is an arxiv ID and compare with native_id
                               if arxiv_id_from_native:
                                   if id_value == f"arXiv:{arxiv_id_from_native}" or f"oai:arXiv.org:{match.group(group)}" == native_id:
                                       relationship = 'self'
                           elif namespace == 'doi' and _cut_stub(match.group(group), identifier[match.end():]):
                               continue   # oxjob #2514: a DOI cut at whitespace is no DOI; the string may hold another id
                           else:
                               id_value = match.group(group)
                           
                           results.append({
                               "id": id_value,
                               "namespace": namespace.split('_')[0],
                               "relationship": relationship
                           })
                           break
                       except Exception:
                           continue
           except Exception:
               continue
       
       # add native_id
       if native_id:
           results.append({
               "id": native_id,
               "namespace": "pmh",
               "relationship": "self"
           })

       # oxjob #880 P3: some OAI endpoints put the record's DOI IN the OAI identifier itself --
       # native_id like "doi:10.57451/lhd.a.cxsmap7_nustar.101329.1" (Open MIND is 5.99M of the
       # 6.43M cases). Nothing read it, so merge_key.doi stayed NULL and 6M records fell to the
       # title anchor, minting shells instead of attaching to their DataCite works.
       #
       # This READS an explicit doi: scheme the repository itself supplied. It is NOT the rule
       # removed 2025-04-23 ("causing matching issues with arxiv due to doi") -- that one
       # FABRICATED 10.48550/arxiv.* DOIs from oai:arXiv.org ids. Do not revert this from memory
       # of that revert.
       #
       # Anchored on the doi: prefix, never the bare DOI pattern: these same records carry a
       # CITED-REFERENCE DOI in their URL slot, and the unanchored pattern would attach ~6M
       # records to the wrong work (oxjob #880 evidence/q40: all 6,432,183 doi:-prefixed
       # native_ids parse as valid DOIs, zero false positives).
       # Skipped when dc:identifier already yielded a DOI -- 444,188 records carry both, and the
       # trailing dedup keys on relationship so it alone would not collapse the pair.
       if not any(r.get("namespace") == "doi" for r in results):
           try:
               m = re.match(r"^doi:(10\.\d{4,9}/\S+)$", native_id)
               if m:
                   results.append({
                       "id": m.group(1),
                       "namespace": "doi",
                       "relationship": "self"
                   })
           except Exception:
               pass
       
       # deduplicate
       seen = set()
       unique_results = []
       for r in results:
           try:
               key = (r['id'], r['namespace'], r['relationship'])
               if key not in seen:
                   seen.add(key)
                   unique_results.append(r)
           except Exception:
               continue
       
       return unique_results
       
   except Exception as e:
       print(f"Error in extract_ids: {str(e)}")
       return []

# plain (non-pandas) UDF, as both notebooks had it. @TODO from Repo.py stands: convert to a
# pandas UDF -- repo_parsed is slow and this runs per row.
extract_ids_udf = F.udf(extract_ids, ArrayType(id_struct_type))
