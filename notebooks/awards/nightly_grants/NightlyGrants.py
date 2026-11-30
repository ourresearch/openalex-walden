# Databricks notebook source
# MAGIC %md
# MAGIC # Nightly grants
# MAGIC Builds the grant tables every night: stable award ids (`award_entities` / `award_keys`), `openalex_awards`, `award_id_aliases`,
# MAGIC `work_awards` (links on merged-away works move to the surviving work) and `awards_api`, then publishes changed award
# MAGIC documents, redirects and capped deletes to search. Replaces the RefreshAwards release chain (09-30).
# MAGIC Every check runs before the first registry state change or table swap; a failed night leaves yesterday's tables in place
# MAGIC and the next night simply runs again. Config: `config.prod.json` next to this notebook; the `overrides_json` parameter
# MAGIC merges on top (e.g. `{"stop_before_apply": true, "sync": {"mode": "observe"}}` for a check run that changes nothing public).

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("overrides_json", "")
dbutils.widgets.text("databricks_run_id", "")
PACKAGE_ROOT = os.getcwd()                            # this notebook's folder in the git checkout
config = json.load(open(os.path.join(PACKAGE_ROOT, "config.prod.json")))
overrides = json.loads(dbutils.widgets.get("overrides_json") or "{}")
for key, value in overrides.items():
    config[key] = {**config[key], **value} if isinstance(value, dict) and isinstance(config.get(key), dict) else value
config["package_root"] = PACKAGE_ROOT
sys.path.insert(0, os.path.join(PACKAGE_ROOT, "lib"))

from nightly_runtime import Nightly
import build_awards, work_awards, award_relations, award_usd, award_recipients, create_api, sync_awards, pdf_backfill, funding_links

spark.conf.set("spark.sql.ansi.enabled", "false")   # the deployed chain ran with ANSI off
c = Nightly(spark, config, dbutils.widgets.get("databricks_run_id") or None)
mode = config["sync"]["mode"]
assert mode in ("none", "observe", "elasticsearch"), "SYNC_MODE"
print("run", c.run_id, "overrides", json.dumps(overrides))

# COMMAND ----------

try:
    c.start()
    c.bind_inputs()
    build_awards.run(c)
    work_awards.run(c)
    award_relations.run(c)                        # sub-award links onto awards_candidate (no work-link change)
    award_usd.run(c)                              # amount_usd + basis (start-date rate; `amount` untouched)
    award_recipients.run(c)                       # recipient countries / regions from award_recipients_raw (uses amount_usd)
    create_api.run(c)                             # API payload; the research flag is added inside, after the institution match
    search = sync_awards.Search(c, dbutils) if mode != "none" else None
    if search:
        sync_awards.stage(c, search)
    if config.get("stop_before_apply"):
        c.finish("CHECKED")                           # everything built and checked; registry state and public tables untouched
    else:
        build_awards.apply(c)                         # logs each status/redirect transition, then applies it
        # carried state first: every id that becomes public below has its bindings carried
        c.artifact("bindings_final_carry", f"SELECT observation_key,stable_id,family,coalesce(payload.provenance,family) source FROM {c.r}bindings_final")
        c.swap({c.p + "award_bindings_last": c.r + "bindings_final_carry", c.p + "award_merge_doi_pairs": c.r + "merge_doi_pairs"})
        o = c.outputs
        # audit superset first, work_awards, then tonight's exact audit: a SUPPRESSed link's funder is never lost (list_legs.audit_superset)
        first = work_awards.list_legs.audit_superset(c)
        c.swap({**({o["list_audit"]: first} if first else {}),
                o["awards"]: c.r + "awards_candidate", o["aliases"]: c.r + "aliases_candidate",
                o["work_awards"]: c.r + "work_awards_candidate", o["api"]: c.r + "api_candidate",
                **({o["relations"]: c.r + "relations_candidate"} if "relations" in o else {})})
        if first:
            c.swap({o["list_audit"]: c.r + "list_audit"})
        if mode == "elasticsearch":
            sync_awards.publish(c, search)
        build_awards.mark_published(c)
        c.finish("SUCCEEDED" if mode == "elasticsearch" else "SUCCEEDED_NO_SEARCH")
except BaseException as exc:
    try:
        c.finish("FAILED", f"{type(exc).__name__}: {exc}"[:4000])
    finally:
        raise

# COMMAND ----------

# Shadow (oxjob #2014): the funding links table, one row per funding claim with its source, built from tonight's links after the
# night is public (a check run builds it in its own scratch and publishes nothing). Nothing reads it yet, so a failure is reported
# here and never raised: it can't change tonight's result.
if config.get("funding_links"):
    try:
        funding_links.run(c)
    except Exception as exc:
        c.counts["funding_links_error"] = f"{type(exc).__name__}: {exc}"[:2000]
        print("funding_links (shadow) failed; tonight's grants are unaffected:", c.counts["funding_links_error"])

# COMMAND ----------

# The night above is finished and public. PDF grant-number matches for funders whose grant feed just became public are added
# here (read by tomorrow's link build). The step never raises and holds no lock: it can't change tonight's result.
if not config.get("stop_before_apply"):
    pdf_backfill.run(c)

# COMMAND ----------

print(json.dumps(dict(run_id=c.run_id, counts=c.counts), default=str)[:20000])
