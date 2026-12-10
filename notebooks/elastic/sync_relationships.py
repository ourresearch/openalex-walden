# Databricks notebook source
# NOTE: Like sync_study_designs, this tiny closed-vocabulary entity builds its API table and
# syncs it to Elasticsearch in one notebook.
#
# "relationships" (link types from the /link-types rename, oxjob #2481) is the vocabulary of work-to-work links:
# citation (a work's referenced_works, oxjob #1490), the three part-of kinds of works.parent_works[].link_type
# (subwork, component, data-series: oxjob #2724; volume and part until 7 Dec 2026), written by
# notebooks/end2end/CreateWorkParents, review (oxjob #2481, rows of work_links built from
# work_review_links), and the three pull notices retraction, withdrawal and removal (oxjob #2264, rows of work_links
# built from work_pull_notice_links), and translation (oxjob #2536, rows of work_links built from
# work_translation_links), and summary (oxjob #2535, rows of work_links built from work_summary_links), and
# formalization (oxjob #2997, rows of work_links built from work_formalization_links). This notebook only describes and
# counts them; the API's /links serves the links themselves.
# It writes the same records to two indexes: work-relationships-v1 (ids https://openalex.org/relationships/<slug>,
# served at /relationships) and link-types-v1 (ids https://openalex.org/link-types/<slug>, served at /link-types).
# /relationships redirects to /link-types after the notice period (oxjob #2481); then the first index can go.
#
# Naming rule (Jason, 15 Nov 2026, oxjob #1490): a relationship value is a NOUN that names the link itself, not one
# end of it (citation, retraction, review), so it reads the same from either work; the description reads from the work
# that carries the link ("The work is ..."). Each value lists its standard_terms: the same link in standard
# vocabularies (Dublin Core, schema.org, DataCite, Crossref, DCAT), so RDF users get their predicate while the API
# stays in nouns. A standard term can be broader than ours: all four part-of kinds are isPartOf. Since oxjob #2264
# (Jason, 22 Nov 2026) each standard term says how close it is in `match`, with SKOS's mapping levels: exact (the same
# link), close (the same idea said another way: the inverse link, or the notice's own type), broad (theirs also covers
# more), narrow (theirs covers only part of ours), related (a status or a date, not a link).

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

TABLE = "openalex.common.work_relationships_api"
HASH = "openalex.common.work_relationships_api_hash"
def hash_expr(terms_sql="to_json(standard_terms)"):
    return f"""xxhash64(CONCAT_WS('|',
    COALESCE(display_name, ''),
    COALESCE(description, ''),
    COALESCE(CAST(works_count AS STRING), ''),
    COALESCE({terms_sql}, '')
))"""
HASH_EXPR = hash_expr()

# key, display_name, description. Keep in step with openalex-elastic-api (tests) and the help page.
VOCAB = [
    ("citation", "Citation", "The work cites another work: that work is in its reference list."),
    # oxjob #2724: the parts of works. A piece that stands on its own is a subwork (it shows and counts like any work);
    # a piece that depends on its whole is a component (left out of the default view and of entity counts, as a
    # data-series record is). volume and part retired on 7 Dec 2026 (RETIRED below).
    ("subwork", "Subwork",
     "The work is a subwork of another work: a work in its own right, with its own title and usually its own "
     "authors, published inside a larger work, such as a chapter in an edited book, a paper in a proceedings volume, "
     "an article in an issue or a signed encyclopedia entry."),
    ("component", "Component",
     "The work is a component of another work: a piece that depends on that work for its meaning and is not a work "
     "of its own, such as a figure, table, supplement, data file, page or front matter."),
    ("data-series", "Data series",
     "The work is one record of a data series: datasets published separately that share an instrument and method."),
    ("review", "Review",
     "The work reviews another work: an evaluation of that specific work by someone other than its authors, such as "
     "a peer review, preprint review or book review (a literature review article is the work type review, not this "
     "link)."),
    # oxjob #2264 (Jason approved 22 Nov 2026): the pull notices. Crossref's update types name them but define none; these
    # definitions are ours (crosswalk of 15 vocabularies: oxjobs #2264 work/pull_notice_crosswalk.md). When a source does
    # not say which of the three it is (Retraction Watch, PubMed), the link is a retraction, as those sources call it.
    ("retraction", "Retraction",
     "The work is a notice that another work should no longer be relied on. The work it retracts usually stays online, "
     "marked as retracted."),
    ("withdrawal", "Withdrawal",
     "The work is a notice that another work was withdrawn, usually soon after it appeared and for a publishing reason "
     "such as a duplicate or an editorial error. Its content may be gone."),
    ("removal", "Removal",
     "The work is a notice that another work's content was taken down, usually for legal or safety reasons, while its "
     "record stays."),
    # oxjob #2536 (crosswalk of 26 vocabularies: that job's work/translation_crosswalk.md). Same shape as summary
    # (oxjob #2535): a work made from another work, linked from it. The line between them (Jason, 22 Nov 2026: a
    # translation is "a summary at compression equals 0 and language equals some other language"; FRBR, Z39.14): the
    # text rendered in another language is a translation; a condensed account of its content, in any language, is a
    # summary; an abridged edition of the same text is the same work (FRBR).
    ("translation", "Translation",
     "The work is a translation of another work: that work's text rendered in another language, published as its own "
     "work (such as an article in an English edition of a Russian journal). A condensed account of its content, in any "
     "language, is a summary; a translated title or abstract inside one record, or a free adaptation, is neither."),
    # oxjob #2535: a summary of another work is its own work, linked to the work it summarizes (crosswalk of 20
    # vocabularies: oxjobs #2535 work/summary_crosswalk.md). Defined by what it does, not by length or publication: a
    # condensed account of the other work's content, in any language, separate from that work's own abstract.
    ("summary", "Summary",
     "The work summarizes another work: it gives a condensed account of that work's content, separate from the work's "
     "own abstract, by its authors or anyone else (an abstracting service's abstract, a digest entry, a research "
     "highlight, a plain-language summary, an agent's summary)."),
    # oxjob #2997: a formalization of another work is its own work (Lean code, an Isabelle theory...), credited to
    # whoever made it, linked to the work it formalizes. The border cases (that job's page, section 12): in = by an AI or
    # a person, whole or part, statements only, one that finds the work wrong, the authors' own; out = a simulation
    # matched to figures or a re-run of code (replication, reproduction), a formal proof of a problem the work only posed
    # (citation), an executable paper's own code, claims extracted into a graph.
    ("formalization", "Formalization",
     "The work is a formalization of another work: it states some of that work's content (its theorems, proofs, models "
     "or specifications) in a formal language built for machine checking, such as a proof assistant, an automated "
     "prover or a model checker, or it presents such a formalization as its main contribution. The link records that "
     "relation. It does not say how much is covered, whether the checking succeeded, or whether either work is right."),
    # oxjob #3261 (clinical trials SCHEMA § 5.1): the links from a work to a clinical trial, besides citation (a work that
    # names a trial's registry number). Works carry them in clinical_trials[].link_type; the API keeps them out of every
    # list until clinical trials launch.
    ("results", "Results",
     "The work reports results from a clinical trial's participants: its main results, or a secondary, follow-up or "
     "pooled analysis."),
    ("protocol", "Protocol",
     "The work is a clinical trial's protocol or statistical analysis plan, whenever it was published."),
    ("registration", "Registration",
     "The work is a copy of one of a clinical trial's registry records."),
]

# oxjob #2724: the part-of values retired on 7 Dec 2026. A row is published only while works still carry the value
# (the night the new values land, this notebook may run before or after the build that writes them).
RETIRED = [
    ("volume", "Volume",
     "The work is in a book or proceedings volume: a chapter, entry, front matter or paper of that volume."),
    ("part", "Part",
     "The work is declared part of another work in some other way: an article in an issue, a dataset in a "
     "collection, a component of a project."),
]

# The same link in standard vocabularies (vocabulary, term, url, match), per value. Keep in step with the help page.
# match is the SKOS mapping level of their term against ours (see the header): exact, close, broad, narrow or related.
_DCTERMS = ("Dublin Core", "isPartOf", "http://purl.org/dc/terms/isPartOf", "broad")
_SCHEMA = ("schema.org", "isPartOf", "https://schema.org/isPartOf", "broad")
_DATACITE_DOCS = "https://datacite-metadata-schema.readthedocs.io/en/4.7/appendices/appendix-1/relationType/"
_DATACITE = ("DataCite", "IsPartOf", _DATACITE_DOCS + "#ispartof", "broad")
_CROSSREF = ("Crossref", "isPartOf",
             "https://www.crossref.org/documentation/schema-library/markup-guide-metadata-segments/relationships/", "broad")
_PART_OF = [_DCTERMS, _SCHEMA, _DATACITE, _CROSSREF]
# oxjob #2264: sources for the pull-notice crosswalk.
# oxjob #3261: sources for the clinical-trial link types.
_CTGOV = "https://clinicaltrials.gov/data-api/about-api/study-data-structure"
_FHIR_STUDY = "https://hl7.org/fhir/R5/researchstudy-definitions.html"
_CROSSREF_TRIALS = "https://www.crossref.org/documentation/schema-library/markup-guide-metadata-segments/clinical-trials/"
_CROSSMARK = "https://www.crossref.org/documentation/crossmark/participating-in-crossmark/"
_CITO_RETRACTS = ("CiTO", "retracts", "http://purl.org/spar/cito/retracts")
_RW_GUIDE = "https://retractionwatch.com/retraction-watch-database-user-guide/"
_RW_REASONS = ("https://retractionwatch.com/retraction-watch-database-user-guide/"
               "retraction-watch-database-user-guide-appendix-b-reasons/")
_NLM = "https://www.nlm.nih.gov/bsd/policy/errata.html"
_WOS = "https://webofscience.help.clarivate.com/en-us/Content/document-types.html"
_EPMC = "https://europepmc.org/AboutArticleStatusMonitor"
_ELSEVIER = "https://www.elsevier.com/about/policies-and-standards/article-withdrawal"
_NISO_CREC = "https://www.niso.org/publications/rp-45-2024-crec"
_COPE = "https://publicationethics.org/guidance/guideline/retraction-guidelines"
_WD_P5824 = ("Wikidata", "P5824", "https://www.wikidata.org/wiki/Property:P5824")
_FABIO = ("FaBiO", "RetractionNotice", "http://purl.org/spar/fabio/RetractionNotice")
_MESH = ("MeSH", "Retraction Notice", "http://id.nlm.nih.gov/mesh/D016440")
STANDARD_TERMS = {
    "citation": [
        ("Dublin Core", "references", "http://purl.org/dc/terms/references", "broad"),
        ("schema.org", "citation", "https://schema.org/citation", "exact"),
        ("DataCite", "References", _DATACITE_DOCS + "#references", "exact"),
        ("DataCite", "Cites", _DATACITE_DOCS + "#cites", "exact"),
        ("Crossref", "references", _CROSSREF[2], "exact"),
        ("CiTO", "cites", "http://purl.org/spar/cito/cites", "exact"),
    ],
    # oxjob #2724 (crosswalk of 27 vocabularies and 20 comparable graphs: that job's work/parthood_crosswalk.md and
    # work/prior_art_graphs.md). DataCite's IsPublishedIn ("A is published inside B, but is independent of other
    # things published inside B") is a subwork exactly; Wikidata's "published in", LC's "aggregated by" and RDA's
    # "is aggregated by" say the same thing from the whole; every plain isPartOf is broader.
    "subwork": [
        ("DataCite", "IsPublishedIn", _DATACITE_DOCS + "#ispublishedin", "exact"),
        ("Wikidata", "P1433", "https://www.wikidata.org/wiki/Property:P1433", "close"),
        ("LC Relationship", "aggregatedby", "http://id.loc.gov/vocabulary/relationship/aggregatedby", "close"),
        ("RDA", "is aggregated by", "http://rdaregistry.info/Elements/e/P20320", "close"),
        _DCTERMS, _SCHEMA, _DATACITE, _CROSSREF,
    ],
    # LC's "contained in" (partof) is defined as a part essential to the whole; the plain isPartOf terms are broader.
    "component": [("LC Relationship", "partof", "http://id.loc.gov/vocabulary/relationship/partof", "close")] + _PART_OF,
    "data-series": _PART_OF + [("DCAT", "inSeries", "https://www.w3.org/ns/dcat#inSeries", "exact"),
                               ("Wikidata", "P179", "https://www.wikidata.org/wiki/Property:P179", "close")],
    # retired 7 Dec 2026 (oxjob #2724), kept for the night they may still be published
    "volume": [_DCTERMS, _SCHEMA, ("DataCite", "IsPublishedIn", _DATACITE_DOCS + "#ispublishedin", "close"), _CROSSREF],
    "part": _PART_OF,
    # oxjob #2481 (crosswalk of 24 vocabularies: that job's work/review_crosswalk.md): the four exact equivalents first,
    # then two broader terms. CiTO's reviews types a citation, so a literature review may use it for every paper it
    # surveys; schema.org's itemReviewed also covers product and service reviews.
    "review": [
        ("Crossref", "isReviewOf", _CROSSREF[2], "exact"),
        ("DataCite", "Reviews", _DATACITE_DOCS + "#reviews", "exact"),
        ("Wikidata", "P6977", "https://www.wikidata.org/wiki/Property:P6977", "exact"),
        ("LC Relationship", "reviewof", "http://id.loc.gov/vocabulary/relationship/reviewof", "exact"),
        ("schema.org", "itemReviewed", "https://schema.org/itemReviewed", "broad"),
        ("CiTO", "reviews", "http://purl.org/spar/cito/reviews", "broad"),
    ],
    # oxjob #2264: exact and close terms first, then broader, narrower and related ones. Most indexes and ontologies
    # fold withdrawals and removals into retraction (broad); Crossref alone has all three. Wikidata's P5824 "retracted
    # by" is the same link read from the retracted work (close). Notice types (MeSH, FaBiO, Web of Science) name the
    # notice, not the link.
    "retraction": [
        ("Crossref", "retraction", _CROSSMARK, "exact"),
        _CITO_RETRACTS + ("exact",),
        ("JATS", "retracted-article",
         "https://jats.nlm.nih.gov/archiving/tag-library/1.4/attribute/related-article-type.html", "exact"),
        ("NISO CREC", "retraction", _NISO_CREC, "close"),
        ("COPE", "retraction", _COPE, "close"),
        ("ICMJE", "retraction",
         "https://www.icmje.org/recommendations/browse/publishing-and-editorial-issues/corrections-and-version-control.html",
         "close"),
        ("Elsevier", "article retraction", _ELSEVIER, "close"),
        ("Web of Science", "Retraction", _WOS, "close"),
        _WD_P5824 + ("close",),
        ("Retraction Watch", "Retraction", _RW_GUIDE, "broad"),
        ("PubMed", "RetractionOf", _NLM, "broad"),
        ("Scopus", "Erratum", "https://supportcontent.elsevier.com/Support%20Hub/Scopus/Scopus_ContentCoverage_Guide_WEB.pdf",
         "broad"),
        ("Europe PMC", "Retraction of", _EPMC, "broad"),
        _FABIO + ("broad",),
        _MESH + ("broad",),
    ],
    "withdrawal": [
        ("Crossref", "withdrawal", _CROSSMARK, "exact"),
        ("Web of Science", "Item Withdrawal", _WOS, "close"),
        _CITO_RETRACTS + ("broad",),
        ("Retraction Watch", "Retraction", _RW_GUIDE, "broad"),
        ("PubMed", "RetractionOf", _NLM, "broad"),
        _WD_P5824 + ("broad",),
        _FABIO + ("broad",),
        _MESH + ("broad",),
        ("Elsevier", "article withdrawal", _ELSEVIER, "narrow"),
        ("Europe PMC", "preprint-withdrawal", _EPMC, "narrow"),
        ("DataCite", "Withdrawn",
         "https://datacite-metadata-schema.readthedocs.io/en/4.7/appendices/appendix-1/dateType/#withdrawn", "related"),
    ],
    "removal": [
        ("Crossref", "removal", _CROSSMARK, "exact"),
        ("NISO CREC", "removal", _NISO_CREC, "close"),
        ("COPE", "retraction with removal", _COPE, "close"),
        ("Elsevier", "article removal", _ELSEVIER, "close"),
        ("Retraction Watch", "Removed", _RW_REASONS, "close"),
        _CITO_RETRACTS + ("broad",),
        ("PubMed", "RetractionOf", _NLM, "broad"),
        _FABIO + ("broad",),
        _MESH + ("broad",),
        ("Europe PMC", "preprint-removal", _EPMC, "narrow"),
        ("DataCite", "tombstone", "https://support.datacite.org/docs/tombstone-pages", "related"),
    ],
    # oxjob #2536 (crosswalk of 26 vocabularies, work/translation_crosswalk.md): every standard with this link names it
    # "translation (of)" and points it from the translation to the original. Five exact terms, then two broader ones:
    # Wikidata's P629 (what its scholarly items mostly use) also covers editions; Dublin Core isVersionOf covers
    # versions and adaptations.
    "translation": [
        ("DataCite", "IsTranslationOf", _DATACITE_DOCS + "#istranslationof", "exact"),
        ("Crossref", "isTranslationOf", _CROSSREF[2], "exact"),
        ("Wikidata", "P9745", "https://www.wikidata.org/wiki/Property:P9745", "exact"),
        ("schema.org", "translationOfWork", "https://schema.org/translationOfWork", "exact"),
        ("LC Relationship", "translationof", "http://id.loc.gov/vocabulary/relationship/translationof", "exact"),
        ("Wikidata", "P629", "https://www.wikidata.org/wiki/Property:P629", "broad"),
        ("Dublin Core", "isVersionOf", "http://purl.org/dc/terms/isVersionOf", "broad"),
    ],
    # oxjob #2535: the library standards name this link (exact); Crossref and DataCite have no summary relation, so their
    # generic derivation terms are broader; PubMed's pair covers patient summaries only (narrow).
    "summary": [
        ("LC Relationship", "summaryof", "http://id.loc.gov/vocabulary/relationship/summaryof", "exact"),
        ("RDA", "is summary of", "http://rdaregistry.info/Elements/w/P10179", "exact"),
        ("FRBR core", "summarizationOf", "http://purl.org/vocab/frbr/core#summarizationOf", "exact"),
        ("PubMed", "OriginalReportIn", "https://dtd.nlm.nih.gov/ncbi/pubmed/out/pubmed_250101.dtd", "narrow"),
        ("Crossref", "isDerivedFrom", _CROSSREF[2], "broad"),
        ("DataCite", "IsDerivedFrom", _DATACITE_DOCS + "#isderivedfrom", "broad"),
        ("CiTO", "containsAssertionFrom", "http://purl.org/spar/cito/containsAssertionFrom", "broad"),
        ("schema.org", "isBasedOn", "https://schema.org/isBasedOn", "broad"),
        ("Wikidata", "P144", "https://www.wikidata.org/wiki/Property:P144", "broad"),
    ],
    # oxjob #2997: formalization.yaml (the metadata file AI-math labs and Lean projects put beside a formalization)
    # names this relation from the formalization to its source; its spec gives no definitions, so close, not exact. No
    # registry has a formalization relation, so their generic derivation terms are broader.
    "formalization": [
        ("formalization.yaml", "formalizes", "https://github.com/mathlib-initiative/formalization.yaml", "close"),
        ("formalization.yaml", "adapts", "https://github.com/mathlib-initiative/formalization.yaml", "close"),
        ("DataCite", "IsDerivedFrom", _DATACITE_DOCS + "#isderivedfrom", "broad"),
        ("Crossref", "isDerivedFrom", _CROSSREF[2], "broad"),
        ("schema.org", "isBasedOn", "https://schema.org/isBasedOn", "broad"),
        ("PROV", "wasDerivedFrom", "http://www.w3.org/ns/prov#wasDerivedFrom", "broad"),
    ],
    # oxjob #3261 (SCHEMA § 5.1; crosswalk in oxjob #3244 evidence/prior-art-aggregators-and-links.md). Crossref's
    # clinical-trial numbers say when a paper appeared relative to the results (preResults, results, postResults), not
    # what it is, so each is narrower or broader than ours; no standard names a registry copy.
    "results": [
        ("ClinicalTrials.gov", "RESULT", _CTGOV, "close"),
        ("FHIR", "ResearchStudy.result", _FHIR_STUDY + "#ResearchStudy.result", "close"),
        ("Crossref", "results", _CROSSREF_TRIALS, "narrow"),
        ("Crossref", "postResults", _CROSSREF_TRIALS, "narrow"),
    ],
    "protocol": [
        ("PubMed", "Clinical Trial Protocol", "https://www.nlm.nih.gov/mesh/pubtypes.html", "close"),
        ("SPIRIT", "protocol", "https://www.spirit-statement.org/", "related"),
        ("Crossref", "preResults", _CROSSREF_TRIALS, "broad"),
    ],
    "registration": [],
}
assert set(STANDARD_TERMS) == {v[0] for v in VOCAB + RETIRED}, "every relationship, retired ones too, lists its standard terms"
MATCH_LEVELS = ("exact", "close", "broad", "narrow", "related")
assert all(len(t) == 4 and t[3] in MATCH_LEVELS for ts in STANDARD_TERMS.values() for t in ts), \
    "every standard term is (vocabulary, term, url, match) with a SKOS match level"

# COMMAND ----------

# Snapshot existing hashes for change detection
if spark.catalog.tableExists(TABLE):
    # Tables built before standard_terms existed hash it as empty, so adding it bumps updated_date once.
    old_terms = "to_json(standard_terms)" if "standard_terms" in spark.table(TABLE).columns else "CAST(NULL AS STRING)"
    spark.sql(f"CREATE OR REPLACE TABLE {HASH} AS SELECT id, updated_date, {hash_expr(old_terms)} AS content_hash FROM {TABLE}")
else:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {HASH} (id STRING, updated_date TIMESTAMP, content_hash BIGINT)")
print("Hash snapshot complete")

# COMMAND ----------

# Rebuild work_relationships_api. works_count = works that carry a link of that kind (citation: works with a reference
# list match; part-of: works with a parent of that kind), every work counted (children are often outside the default
# view, and the filter the record links to shows them all), once per kind.
# Before the first End 2 End that carries the column, openalex_works has no parent_works: counts are 0 until then
# instead of failing the common-entities job.
if "parent_works" in spark.table("openalex.works.openalex_works").columns:
    counts_sql = """
        SELECT relationship AS slug, COUNT(*) AS works_count
        FROM (SELECT DISTINCT w.id,
                     -- oxjob #2481: the key is link_type from night 2026-12-07 (relationship before); read either.
                     coalesce(get_json_object(to_json(p), '$.link_type'),
                              get_json_object(to_json(p), '$.relationship')) AS relationship
              FROM openalex.works.openalex_works w
              LATERAL VIEW explode(w.parent_works) AS p)
        GROUP BY relationship"""
else:
    print("openalex_works has no parent_works column yet: counts are 0")
    counts_sql = "SELECT CAST(NULL AS STRING) AS slug, CAST(0 AS BIGINT) AS works_count WHERE FALSE"

citation_sql = """
    SELECT 'citation' AS slug, COUNT(*) AS works_count
    FROM openalex.works.openalex_works WHERE referenced_works_count > 0"""

# review (oxjob #2481): the works that review another work, from the links table the Work Links job builds.
review_sql = """
    SELECT 'review' AS slug, COUNT(DISTINCT origin_work_id) AS works_count
    FROM openalex.works.work_links WHERE relationship = 'review'"""

# pull notices (oxjob #2264): the notices of each kind, from the same links table (the works they pull carry the list
# pull_notice_works).
pull_notice_sql = """
    SELECT relationship AS slug, COUNT(DISTINCT origin_work_id) AS works_count
    FROM openalex.works.work_links WHERE relationship IN ('retraction', 'withdrawal', 'removal')
    GROUP BY relationship"""

# translation (oxjob #2536): the works that are a translation of another work, from the same links table.
translation_sql = """
    SELECT 'translation' AS slug, COUNT(DISTINCT origin_work_id) AS works_count
    FROM openalex.works.work_links WHERE relationship = 'translation'"""

# summary (oxjob #2535): the works that summarize another work, from the same links table.
summary_sql = """
    SELECT 'summary' AS slug, COUNT(DISTINCT origin_work_id) AS works_count
    FROM openalex.works.work_links WHERE relationship = 'summary'"""

# oxjob #2724: a retired part-of value is published only while works still carry it.
live_part_slugs = {r.slug for r in spark.sql(counts_sql).collect() if r.slug}
vocab_rows = VOCAB + [row for row in RETIRED if row[0] in live_part_slugs]
spark.createDataFrame(
    [(slug, name, desc, [dict(zip(("vocabulary", "term", "url", "match"), t)) for t in STANDARD_TERMS[slug]])
     for slug, name, desc in vocab_rows],
    "slug STRING, display_name STRING, description STRING, "
    "standard_terms ARRAY<STRUCT<vocabulary: STRING, term: STRING, url: STRING, match: STRING>>",
).createOrReplaceTempView("work_relationship_vocab")

# formalization (oxjob #2997): the works that formalize another work, from the same links table.
formalization_sql = """
    SELECT 'formalization' AS slug, COUNT(DISTINCT origin_work_id) AS works_count
    FROM openalex.works.work_links WHERE relationship = 'formalization'"""

# results, protocol, registration (oxjob #3261): the works that carry a link of that kind to a clinical trial. Before the
# works carry clinical_trials (the End 2 End that ships it), counts are 0 and the records link to no works list.
works_have_trials = "clinical_trials" in spark.table("openalex.works.openalex_works").columns
trial_links_sql = """
    SELECT t.link_type AS slug, COUNT(DISTINCT w.id) AS works_count
    FROM openalex.works.openalex_works w LATERAL VIEW explode(w.clinical_trials) AS t
    WHERE t.link_type IN ('results', 'protocol', 'registration')
    GROUP BY t.link_type""" if works_have_trials else \
    "SELECT CAST(NULL AS STRING) AS slug, CAST(0 AS BIGINT) AS works_count WHERE FALSE"
trial_url = ("CONCAT('https://api.openalex.org/works?filter=clinical_trials.link_type:', v.slug)" if works_have_trials
             else "CAST(NULL AS STRING)")

spark.sql(f"""
CREATE OR REPLACE TABLE {TABLE} AS
WITH counts AS ({counts_sql} UNION ALL {citation_sql} UNION ALL {review_sql} UNION ALL {pull_notice_sql}
                UNION ALL {translation_sql} UNION ALL {summary_sql} UNION ALL {formalization_sql}
                UNION ALL {trial_links_sql})
SELECT
    CONCAT('https://openalex.org/relationships/', v.slug) AS id,
    v.display_name,
    v.description,
    v.standard_terms,
    COALESCE(c.works_count, 0) AS works_count,
    -- review: no works filter selects the reviews themselves; works reviewed are reviewed_by_count:>0. The pull
    -- notices likewise: the works they pull are pull_notice_works.link_type:<slug> (oxjob #2264).
    CASE v.slug
      WHEN 'citation' THEN 'https://api.openalex.org/works?filter=has_references:true'
      WHEN 'review' THEN CAST(NULL AS STRING)
      WHEN 'retraction' THEN CAST(NULL AS STRING)
      WHEN 'withdrawal' THEN CAST(NULL AS STRING)
      WHEN 'removal' THEN CAST(NULL AS STRING)
      WHEN 'translation' THEN CAST(NULL AS STRING)
      WHEN 'summary' THEN CAST(NULL AS STRING)
      WHEN 'formalization' THEN CAST(NULL AS STRING)
      WHEN 'results' THEN {trial_url}
      WHEN 'protocol' THEN {trial_url}
      WHEN 'registration' THEN {trial_url}
      ELSE CONCAT('https://api.openalex.org/works?filter=parent_works.relationship:', v.slug)
    END AS works_api_url,
    -- review joined the vocabulary on 21 Nov 2026 (oxjob #2481); the pull notices on 23 Nov (oxjob #2264); the rest on 14 Nov.
    CASE WHEN v.slug = 'review' THEN TIMESTAMP '2026-11-21 00:00:00'
         WHEN v.slug IN ('retraction', 'withdrawal', 'removal') THEN TIMESTAMP '2026-11-23 00:00:00'
         -- translation (oxjob #2536): set to the day it ships.
         WHEN v.slug = 'translation' THEN TIMESTAMP '2026-11-23 00:00:00'
         -- summary (oxjob #2535): live 22 Nov 2026 CT (23 Nov UTC).
         WHEN v.slug = 'summary' THEN TIMESTAMP '2026-11-23 00:00:00'
         -- subwork (oxjob #2724): the release of 7 Dec 2026.
         WHEN v.slug = 'subwork' THEN TIMESTAMP '2026-12-07 00:00:00'
         -- formalization (oxjob #2997): live 8 Dec 2026.
         WHEN v.slug = 'formalization' THEN TIMESTAMP '2026-12-08 00:00:00'
         -- results, protocol, registration (oxjob #3261): written 11 Dec 2026, hidden by the API until trials launch.
         WHEN v.slug IN ('results', 'protocol', 'registration') THEN TIMESTAMP '2026-12-11 00:00:00'
         ELSE TIMESTAMP '2026-11-14 00:00:00' END AS created_date,
    CAST(NULL AS TIMESTAMP) AS updated_date
FROM work_relationship_vocab v
LEFT JOIN counts c ON c.slug = v.slug
""")
display(spark.table(TABLE).select("id", "display_name", "works_count"))

# A relationship the pipeline writes but this vocabulary does not describe would be a work pointing at a 404.
unknown = spark.sql(f"""
    WITH counts AS ({counts_sql})
    SELECT slug FROM counts WHERE slug NOT IN (SELECT slug FROM work_relationship_vocab)""").collect()
assert not unknown, f"parent_works carries relationships with no vocabulary row: {[r.slug for r in unknown]}"

# COMMAND ----------

# Set updated_date based on content hash comparison
spark.sql(f"""
WITH new_hashes AS (SELECT id, {HASH_EXPR} AS content_hash FROM {TABLE})
MERGE INTO {TABLE} AS target
USING (
    SELECT n.id,
        CASE
            WHEN p.id IS NULL THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
            WHEN n.content_hash <> p.content_hash THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
            ELSE p.updated_date
        END AS new_updated_date
    FROM new_hashes n
    LEFT JOIN {HASH} p ON n.id = p.id
) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET target.updated_date = source.new_updated_date
""")

# COMMAND ----------

from elasticsearch import Elasticsearch, helpers  # noqa: E402
import logging  # noqa: E402

logging.basicConfig(level=logging.WARNING, format='[%(asctime)s]: %(message)s')
log = logging.getLogger(__name__)

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
INDEX_NAME = "work-relationships-v1"
LINK_TYPES_INDEX = "link-types-v1"   # oxjob #2481: /link-types

# standard_terms (oxjob #1490): displayed, not searched. match (oxjob #2264): the SKOS mapping level.
STANDARD_TERMS_MAPPING = {
    "properties": {
        "vocabulary": {"type": "keyword"},
        "term": {"type": "keyword"},
        "url": {"type": "keyword", "index": False},
        "match": {"type": "keyword"},
    }
}

# Created here on first run; shape copied from study-designs-v1.
INDEX_BODY = {
    "settings": {
        "index": {
            "number_of_shards": 1,
            "number_of_replicas": 1,
            "refresh_interval": "30s",
            "analysis": {
                "normalizer": {"lower": {"filter": ["lowercase"]}},
                "analyzer": {
                    "search_analyzer": {
                        "filter": ["lowercase", "kstem", "stop"],
                        "tokenizer": "standard",
                    }
                },
            },
        }
    },
    "mappings": {
        "properties": {
            "id": {
                "type": "keyword",
                "fields": {"lower": {"type": "keyword", "normalizer": "lower"}},
            },
            "display_name": {
                "type": "text",
                "analyzer": "search_analyzer",
                "fields": {
                    "autocomplete": {
                        "type": "search_as_you_type",
                        "doc_values": False,
                        "max_shingle_size": 2,
                    },
                    "keyword": {"type": "keyword"},
                },
            },
            "description": {"type": "text", "analyzer": "search_analyzer"},
            "standard_terms": STANDARD_TERMS_MAPPING,
            "works_count": {"type": "long"},
            "works_api_url": {"type": "keyword", "index": False},
            "created_date": {"type": "date"},
            "updated_date": {"type": "date"},
        }
    },
}

def as_link_type(row):
    """The same record under its /link-types id; part-of works_api_urls use the parent_works.link_type filter."""
    row = dict(row)
    row["id"] = row["id"].replace("https://openalex.org/relationships/", "https://openalex.org/link-types/")
    if row.get("works_api_url"):
        row["works_api_url"] = row["works_api_url"].replace("parent_works.relationship:", "parent_works.link_type:")
    return row


def write_index(client, index_name, rows):
    if not client.indices.exists(index=index_name):
        client.indices.create(index=index_name, body=INDEX_BODY)
        print(f"Created index {index_name} with explicit mapping")
    else:
        # Fields added after the index was created (standard_terms, oxjob #1490; standard_terms.match, oxjob #2264);
        # a no-op once present.
        client.indices.put_mapping(index=index_name, properties={"standard_terms": STANDARD_TERMS_MAPPING})
    actions = [{"_op_type": "index", "_index": index_name, "_id": r["id"], "_source": r} for r in rows]
    ok, errors = helpers.bulk(client, actions, raise_on_error=False)
    if errors:
        raise RuntimeError(f"{len(errors)} documents failed to index into {index_name}: {errors[:3]}")
    client.indices.refresh(index=index_name)
    live_ids = {r["id"] for r in rows}
    hits = client.search(index=index_name, size=1000, _source=False, query={"match_all": {}})["hits"]["hits"]
    stale = [h["_id"] for h in hits if h["_id"] not in live_ids]
    for doc_id in stale:
        client.delete(index=index_name, id=doc_id)
    print(f"Indexed {ok} documents to {index_name}; deleted {len(stale)} stale")


client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)
try:
    rows = [r.asDict(True) for r in spark.table(TABLE).collect()]   # a dozen rows
    write_index(client, INDEX_NAME, rows)
    write_index(client, LINK_TYPES_INDEX, [as_link_type(r) for r in rows])
finally:
    client.close()
