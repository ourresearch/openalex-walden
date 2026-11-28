#!/usr/bin/env python3
"""How many topic re-scores and keyword re-tags a title / abstract cleanup will queue (oxjob #2704).

The topics and keywords nightlies re-score a work when the key of its title + abstract changes
(notebooks/topics/nightly/text_key.py), at most 1M a night each. A cleanup that only tidies text (a stripped
"Abstract" heading, decoded "\\n" escapes) should queue nothing; one the key does not see as cosmetic queues every
work it touches and can hold real re-scores back for nights (#2059's heading strip, 5.4M works, night 2026-11-20;
#2396's escape decoding, ~1.6M topic rows, night 2026-11-26). Run this on any change to more than ~1M served titles
or abstracts before it ships: if it queues more than ~1M, either teach text_key.py the new cosmetic step (and re-key,
as #2515 / #2704 did) or plan a drain with the queue's owner.

Input: a table or query with columns (id, title, abstract) holding each changed work's NEW title and abstract (the
cleanup's dry-run output). Compared with the work's text in openalex_works_base now.

    python3 scripts/text_key_check.py "SELECT id, new_title AS title, new_abstract AS abstract FROM my_dry_run" | dbsql -
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "notebooks", "topics", "nightly"))
import text_key as K  # noqa: E402

if len(sys.argv) != 2:
    sys.exit(__doc__)
new = sys.argv[1]
base = "openalex.works.openalex_works_base"
cols = []
for name, cut in (("topics", 4000), ("keywords", 6000)):
    cols.append(f"count_if({K.text_key_sql('b.title', 'b.abstract', cut)} <> {K.text_key_sql('n.title', 'n.abstract', cut)}) AS {name}_queued")
print(f"""SELECT count(*) AS works_changed, {', '.join(cols)}
FROM ({new}) n JOIN {base} b ON b.id = n.id""")
