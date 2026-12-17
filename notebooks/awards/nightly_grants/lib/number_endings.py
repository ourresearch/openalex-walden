"""A grant number with and without its ending is one grant (oxjob #3524).

Some funders write one grant two ways, and papers copy either: the MRC's G0401527 is G0401527/1 in Gateway to Research. The generic key
(letters and digits) reads them as two numbers, so a paper that leaves the ending out gets a grant of its own, known only from papers,
beside the funder's record. ENDINGS says, per funder, what the number is and what ending may follow it:

  part     the ending counts the grant's parts, each a grant of its own (/2 is the continuation at the next institution). A number without
           an ending joins the funder's grant when the funder lists exactly one part; with two or more it can't be told and stays apart. A
           number with an ending never joins another part.
  serial   the ending is a running number of the funder's own, so a number without it joins, and one with another serial joins too (a digit
           lost, or our record has none) unless that serial is another grant's: then the paper misprinted the part before it. A grant
           loaded without its serial (FS/06/069) still has it in the link to its record at Europe PMC (FS/06/069/21490): that is read too.

The join is the shell rule's (build_awards.plan): shell_targets' route after FWF's, only for a grant known from papers that no earlier route
placed, into the one direct grant of the same funder. date_guard holds it like any other.
sources/europepmc_grants.sql uses the same patterns to load a registered grant under the number we already serve it under
(test_number_endings.py compares the two).

16 Dec 2026, the night's tables, paper-only grants with links: MRC 958 into one listed part (13,256 links), 64 left apart beside two or three
parts (974 links); British Heart Foundation 427 without a serial (2,556 links), 227 with another (905), 52 left apart (235).
Off unless config number_endings; with it absent every statement renders as before. The same SQL runs on Spark and in DuckDB (tests).
"""
from stable_award_ids import literal

# (funder, what the ending is, the number in group 1 and then its ending, why)
ENDINGS = (
    (4320334626, "part", "^(g[0-9]{6,7}|g[0-9]{2,3}/[0-9]{2,4}|mr/[a-z][0-9]{5}[0-9x])( |-e[0-9]{2})?/[0-9]{1,2}$",
     "Medical Research Council: G0401527/1, G1001029-E01/1, MR/K00316X/1; not its units' programmes (MC_UU_12015/6)"),
    (4320319992, "serial", "^([a-z]{2}/[0-9]{2}/[0-9]{1,3})/[0-9]{4,5}$",
     "British Heart Foundation: PG/06/145/21955; two serials on 3 of 4,296 numbers, each time a misprint in our copy of its reports"),
    (4320320084, "part", "^([0-9]{3})/[0-9]{2}$", "Multiple Sclerosis Society: 619/01; one ending on each of its 48 numbers"),
)


def on(c):
    return bool(c.config.get('number_endings'))


def base_sql(number, funder):
    """The number, lower case, without its funder's ending."""
    n = f"lower(trim({number}))"
    return (f"CASE {funder} " + " ".join(f"WHEN {f} THEN coalesce(nullif(regexp_extract({n},{literal(p)},1),''),{n})" for f, _, p, _ in ENDINGS)
            + f" ELSE {n} END")


def route(c, shells, resolved):
    """(observation_key, n, target_id) for shell_targets, or None when off. shells: its CTE of the paper-only observations."""
    if not on(c):
        return None
    funders = ",".join(str(f) for f, *_ in ENDINGS)
    serial = ",".join(str(f) for f, kind, *_ in ENDINGS if kind == "serial")
    last = lambda n: f"regexp_extract(lower(trim({n})),'([^/]+)$',1)"
    direct = f"""(SELECT funder_id,stable_id,{base_sql('award_key', 'funder_id')} base,{last('award_key')} ending FROM {resolved}
      WHERE is_direct AND funder_id IN ({funders}))"""
    targets = c.artifact('number_ending_targets', f"""SELECT funder_id,base,count(DISTINCT stable_id) n,min(stable_id) target_id
      FROM {direct} d GROUP BY funder_id,base""")
    registered = f"""(SELECT source_funder_id funder_id,lower(regexp_extract(payload.landing_page_url,'gid%3A%22([^%]+)%22',1)) number
      FROM {c.r}raw_observations WHERE payload.provenance='europepmc_grants' AND source_funder_id IN ({serial}))"""
    serials = c.artifact('number_ending_serials', f"""SELECT funder_id,ending,collect_set(base) bases FROM (
        SELECT funder_id,base,ending FROM {direct} d WHERE funder_id IN ({serial})
        UNION ALL SELECT funder_id,{base_sql('number', 'funder_id')} base,{last('number')} ending FROM {registered} e WHERE number<>'') x
      GROUP BY funder_id,ending""")
    return f"""SELECT s.observation_key,t.n,t.target_id FROM {shells} s JOIN {targets} t
        ON t.funder_id=s.funder_id AND t.base={base_sql('s.award_key', 's.funder_id')}
        LEFT JOIN {serials} x ON x.funder_id=s.funder_id AND x.ending={last('s.award_key')}
        WHERE t.base=lower(trim(s.award_key))
          OR s.funder_id IN ({serial}) AND (x.bases IS NULL OR array_contains(x.bases,t.base))"""
