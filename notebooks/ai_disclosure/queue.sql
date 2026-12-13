-- sql-template: run statement by statement by ReadAiDisclosures.py; {{since}} is a date
-- oxjob #2788: which passages may state that AI was used to make a work. Visible works from 2023 on.
-- Full text: up to 5 windows around the patterns, joined by " [...] ". Classes: ft_decl = a declaration pattern; ft_use = "we
-- used ChatGPT to ..."; ft_near = an AI term close to a help word, or a declaration in another language; ft_named = names a
-- chatbot or an LLM, none of the above, read at its first and last mention. Texts with other AI wording are not read: 0 of
-- 60 held a disclosure. Abstracts: abs_t1 strong wording, abs_t2 weaker, abs_t3 any AI term (only where there is no full text).
-- NEVER write a regex word boundary (backslash b) here: on non-ASCII text the engine falls back to its slow path, 5x the
-- cost (measured 12 Dec 2026).

CREATE TABLE IF NOT EXISTS openalex.works.work_ai_disclosure_queue (
  work_id BIGINT, text_kind STRING, text_hash BIGINT, stratum STRING, publication_year INT, type STRING, title STRING,
  source_name STRING, text STRING, queued_at TIMESTAMP
) CLUSTER BY (work_id) COMMENT 'oxjob #2788: passages that may state AI use, for ReadAiDisclosures. Append-only; latest text_hash per work and kind counts';

CREATE TABLE IF NOT EXISTS openalex.works.work_ai_disclosure_scanned (
  work_id BIGINT, text_kind STRING, text_hash BIGINT, scanned_at TIMESTAMP
) CLUSTER BY (work_id) COMMENT 'oxjob #2788: texts the patterns have gone over (xxhash64 of the full text or abstract), hit or not';

-- texts not gone over yet
CREATE OR REPLACE TABLE openalex.works.work_ai_disclosure_todo AS
WITH t AS (
  SELECT id AS work_id, 'fulltext' AS text_kind, fulltext_hash AS text_hash FROM openalex.works.openalex_works
  WHERE NOT is_xpac AND publication_year BETWEEN 2023 AND year(current_date()) + 1 AND has_fulltext AND fulltext_hash IS NOT NULL
    AND updated_date >= '{{since}}'
  UNION ALL
  SELECT id, 'abstract', xxhash64(abstract) FROM openalex.works.openalex_works
  WHERE NOT is_xpac AND publication_year BETWEEN 2023 AND year(current_date()) + 1 AND abstract IS NOT NULL
    AND updated_date >= '{{since}}'
)
SELECT * FROM t LEFT ANTI JOIN openalex.works.work_ai_disclosure_scanned s
  ON s.work_id = t.work_id AND s.text_kind = t.text_kind AND s.text_hash = t.text_hash;

INSERT INTO openalex.works.work_ai_disclosure_queue
WITH base AS (
  SELECT w.*, f.fulltext AS ft, lower(f.fulltext) AS lo
  FROM (SELECT o.id, t.text_hash, o.publication_year, o.type, o.title, o.primary_location.source.display_name AS source_name
        FROM openalex.works.openalex_works o
        JOIN openalex.works.work_ai_disclosure_todo t ON t.work_id = o.id AND t.text_kind = 'fulltext') w
  JOIN openalex.works.work_fulltext f ON f.work_id = w.id
  WHERE length(f.fulltext) > 1000
    AND lower(f.fulltext) RLIKE r'(chat ?gpt|gpt-?[3-6]|openai|claude|gemini|deepseek|copilot|qwen|llama|[^a-z]genai[^a-z]|language model|[^a-z]llms?[^a-z]|generative (ai|artificial)|artificial intelligence|autonomously|[^a-z]ai[- ](assisted|generated|agent|system|model|tool|use|usage|disclosure|declaration|statement)|inteligencia artificial|intelig[êe]ncia artificial|intelligence artificielle|k[üu]nstliche[rn]? intelligenz)'
),
p AS (
  SELECT *,
    'during the preparation of this (work|manuscript|article|paper|study)|declaration of generative ai|generative ai and ai-assisted technologies|(generative )?ai[- ](use |usage |tools? )?(disclosure|declaration|statement)|use of (generative )?(ai|artificial intelligence)[^.]{0,40}(declaration|disclosure|statement)|statement on (the use of )?(generative )?(ai|artificial intelligence)|(declaration|disclosure|statement) (of|on|regarding|about) (the use of )?(generative )?(ai|artificial intelligence)' AS ra,
    r'((we|the authors?|i) (used|utilized|utilised|employed|leveraged|asked|prompted) [^.]{0,40}(chat ?gpt|gpt-?[3-6]|claude|gemini|deepseek|copilot|large language model|[^a-z]llms?[^a-z]|qwen|llama)|(chat ?gpt|gpt-?[3-6]|claude|gemini|deepseek|large language model|qwen|llama)[^.]{0,80}(was|were) used (to|for)|(chat ?gpt|gpt-?[3-6]|claude|gemini|deepseek|ai (agent|system|model)s?)[^.]{0,40}(autonomously|generated (the|this|our)|wrote (the|this))|autonomously (generated|produced|written|derived|discovered|proved|conducted))' AS rb,
    r'(chat ?gpt|gpt-?[3-6]|claude|gemini|deepseek|copilot|language model|[^a-z]llms?[^a-z]|generative (ai|artificial intelligence)|ai[- ]assisted|ai tools?|artificial intelligence)[^.]{0,120}(proofread|polish|grammar|readab|language edit|english|translat|wording|draft(ing|ed)|assistance|manuscript)|(proofread|polish|grammar|readab|language edit|translat|wording|draft(ing|ed)|assist(ed|ance)|manuscript)[^.]{0,120}(chat ?gpt|gpt-?[3-6]|claude|gemini|deepseek|copilot|language model|[^a-z]llms?[^a-z]|generative (ai|artificial intelligence)|ai tools?)|(uso|utiliza[çc][ãa]o|empleo|emprego) d[eao]s? [^.]{0,30}(inteligencia|intelig[êe]ncia) artificial|usage de [^.]{0,30}intelligence artificielle|k[üu]nstliche[rn]? intelligenz[^.]{0,60}(verwendet|genutzt|eingesetzt)' AS rc,
    r'(chat ?gpt|gpt-?[3-6]|openai|[^a-z]claude[^a-z]|[^a-z]gemini[^a-z]|deepseek|[^a-z]copilot[^a-z]|large language model|[^a-z]llms?[^a-z]|generative (ai|artificial intelligence)|[^a-z]genai[^a-z])' AS rn,
    r'(tpg ?tahc|[3-6]-?tpg|ianepo|[^a-z]edualc[^a-z]|[^a-z]inimeg[^a-z]|keespeed|[^a-z]tolipoc[^a-z]|ledom egaugnal egral|[^a-z]s?mll[^a-z]|(ia|ecnegilletni laicifitra) evitareneg|[^a-z]ianeg[^a-z])' AS rrev
  FROM base
),
q AS (SELECT *, regexp_instr(lo, ra) AS a1, regexp_instr(lo, rb) AS b1 FROM p),
q2 AS (SELECT *, CASE WHEN a1 > 0 THEN regexp_instr(substr(lo, a1 + 1800), ra) ELSE 0 END AS a2r,
              CASE WHEN a1 = 0 AND b1 > 0 THEN regexp_instr(substr(lo, b1 + 1000), rb) ELSE 0 END AS b2r,
              CASE WHEN a1 = 0 AND b1 = 0 THEN regexp_instr(lo, rc) ELSE 0 END AS c1 FROM q),
q3 AS (SELECT *, CASE WHEN a2r > 0 THEN a1 + 1799 + a2r ELSE 0 END AS a2, CASE WHEN b2r > 0 THEN b1 + 999 + b2r ELSE 0 END AS b2,
              CASE WHEN c1 > 0 THEN regexp_instr(substr(lo, c1 + 1000), rc) ELSE 0 END AS c2r,
              CASE WHEN a1 = 0 AND b1 = 0 AND c1 = 0 THEN regexp_instr(lo, rn) ELSE 0 END AS n1,
              -- position just after the LAST mention: the first match of the mirrored pattern in the mirrored text
              CASE WHEN a1 = 0 THEN length(lo) + 1 - nullif(regexp_instr(reverse(lo), rrev), 0) ELSE 0 END AS l1 FROM q2)
SELECT id, 'fulltext', text_hash,
  CASE WHEN a1 > 0 THEN 'ft_decl' WHEN b1 > 0 THEN 'ft_use' WHEN c1 > 0 THEN 'ft_near' ELSE 'ft_named' END,
  publication_year, type, title, source_name,
  concat_ws(' [...] ', filter(array(
    CASE WHEN a1 > 0 THEN substr(ft, greatest(a1 - 400, 1), 2200) END,
    CASE WHEN a2 > 0 THEN substr(ft, greatest(a2 - 400, 1), 2200) END,
    CASE WHEN b1 > 0 AND (a1 = 0 OR b1 NOT BETWEEN a1 - 400 AND a1 + 1800) AND (a2 = 0 OR b1 NOT BETWEEN a2 - 400 AND a2 + 1800)
         THEN substr(ft, greatest(b1 - 400, 1), 1400) END,
    CASE WHEN b2 > 0 THEN substr(ft, greatest(b2 - 400, 1), 1400) END,
    CASE WHEN c1 > 0 THEN substr(ft, greatest(c1 - 400, 1), 1400) END,
    CASE WHEN c2r > 0 THEN substr(ft, greatest(c1 + 999 + c2r - 400, 1), 1400) END,
    CASE WHEN n1 > 0 THEN substr(ft, greatest(n1 - 500, 1), 1200) END,
    CASE WHEN l1 > 0 AND l1 > greatest(b1, c1, n1) + 700 AND (b2 = 0 OR l1 NOT BETWEEN b2 - 300 AND b2 + 900)
         THEN substr(ft, greatest(l1 - 600, 1), 1200) END), x -> x IS NOT NULL)) AS text
  , current_timestamp()
FROM q3 WHERE a1 > 0 OR b1 > 0 OR c1 > 0 OR n1 > 0;

INSERT INTO openalex.works.work_ai_disclosure_queue
WITH t AS (
  SELECT o.id, t.text_hash, o.publication_year, o.type, o.title, o.primary_location.source.display_name AS source_name, o.primary_location.source.id AS source_id,
    o.abstract, o.has_fulltext, lower(o.abstract) AS ab,
    '(chat ?gpt|gpt-?[3-6]|gpt-?4o|openai|o[134]-(mini|pro|preview)|claude|anthropic|gemini|deepseek|qwen|llama|grok|copilot|large language models?|llms?|generative (ai|artificial intelligence)|gen ?ai|ai[ -](systems?|agents?|models?|tools?|assistants?|scientists?|co-?scientists?|researchers?|mathematicians?|pipelines?)|artificial intelligence|alphaproof|alphaevolve|alphageometry|axiomprover|ai scientist|agentic|autonomous (ai|agents?|research agents?)|language models?)' AS ait
  FROM openalex.works.openalex_works o
  JOIN openalex.works.work_ai_disclosure_todo t ON t.work_id = o.id AND t.text_kind = 'abstract'
),
c AS (
  SELECT *,
  CASE
    WHEN ab RLIKE concat('(generated|produced|written|authored|derived|discovered|proved|proven|conceived|designed|conducted|performed|carried out|executed|drafted|composed|created|developed|formulated|proposed|identified|obtained|found)( and [a-z]+)?(,? (almost |nearly |essentially )?(entirely|fully|completely|wholly|autonomously|largely|mostly|primarily|substantially|end[- ]to[- ]end|independently))*,? (by|using|with) (an? |the )?', ait)
      OR ab RLIKE concat('(this|the present|the current|our) (paper|article|manuscript|work|study|research|report|note|preprint|letter|essay)[^.]{0,60}(generated|written|produced|authored|conducted|created|drafted|prepared|co-?authored|co-?written)[^.]{0,40}(by|with|using)[^.]{0,30}', ait)
      OR ab RLIKE concat(ait, '[^.]{0,40}(generated|produced|wrote|derived|discovered|proved|found|proposed|conducted|designed|performed|carried out|devised|conjectured|formulated)[^.]{0,40}(the|this|these|our|its) (main |central |key )?(result|proof|theorem|derivation|paper|manuscript|hypothes[ie]s|idea|study|analysis|experiments?|research|findings?|solution|conjecture|bound|formula)')
      OR ab RLIKE '(ai|llm|chatgpt|generative ai)[- ](use |usage )?(disclosure|declaration)|ai-generated (paper|article|manuscript|research|study)|autonomously (generated|produced|written|derived|discovered|proved|conducted)'
      THEN 1
    WHEN ab RLIKE concat('(i|we) (used|employed|utilized|utilised|leveraged|asked|prompted|instructed|tasked|deployed|relied on) [^.]{0,40}', ait, '[^.]{0,60} to (generate|write|derive|prove|discover|conduct|perform|produce|draft|develop|design|formulate|propose|find|identify|solve|code|implement)')
      OR ab RLIKE concat(ait, '.{0,80}autonomous|autonomous.{0,80}', ait)
      THEN 2
    WHEN ab RLIKE ait THEN 3
    ELSE 0
  END AS tier
  FROM t WHERE ab RLIKE ait
    -- the same terms as whole words (ait alone matches hallmark, oxygen air)
    AND ab RLIKE '(chat ?gpt|gpt-?[3-6]|gpt-?4o|openai|(^|[^a-z])(o[134]-(mini|pro|preview)|claude|gemini|llama|grok|copilot|llms?|gen ?ai|ai[ -](systems?|agents?|models?|tools?|assistants?|scientists?|co-?scientists?|researchers?|mathematicians?|pipelines?))([^a-z]|$)|anthropic|deepseek|qwen|language models?|generative (ai|artificial intelligence)|artificial intelligence|alphaproof|alphaevolve|alphageometry|axiomprover|ai scientist|agentic|autonomous (ai|agents?|research agents?))'
)
SELECT id, 'abstract', text_hash, IF(source_id = 'https://openalex.org/S7407156659', 'abs_formal', concat('abs_t', tier)), publication_year,
  type, title, source_name, abstract, current_timestamp()
FROM c WHERE tier IN (1, 2) OR (tier = 3 AND NOT coalesce(has_fulltext, FALSE));

INSERT INTO openalex.works.work_ai_disclosure_scanned SELECT work_id, text_kind, text_hash, current_timestamp()
FROM openalex.works.work_ai_disclosure_todo;
