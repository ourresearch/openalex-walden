-- Clinical trials matching (oxjob #3260): the match key that joins a parsed registration to the matchers' output
-- (contract/match_keys.md, #3244): sha1(norm(registration id) 0x1F kind 0x1F norm(raw name) 0x1F norm(context)),
-- norm = NFKC, whitespace runs to one space, " ,.;" stripped at both ends, casefold. A copy of render_ctgov.match_key,
-- in Python so NFKC and casefold are exactly Python's (SQL lower() is not casefold: ß).
CREATE OR REPLACE FUNCTION __P__match_key(registration_id STRING, kind STRING, raw_name STRING, context STRING)
RETURNS STRING LANGUAGE PYTHON
COMMENT 'oxjob #3260: trials match key (contract/match_keys.md), a copy of render_ctgov.match_key'
AS $$
import hashlib
import re
import unicodedata


def norm(x):
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", x or "")).strip(" ,.;").casefold()


return hashlib.sha1("\x1f".join([norm(registration_id), kind, norm(raw_name), norm(context)]).encode()).hexdigest()
$$
