"""What RecheckReviews does with the answers: one pure function, no Spark, no network (oxjob #2481).

next_state(prev, work, ai, answers, now) -> (rows, withdrawn, confirmed)
  prev     {doi: the row the last run stored}     work  {doi: work id today}     ai  the DOIs of AI-written reviews
  answers  {doi: (status, detail)} from review_hosts.check
  rows     the whole next table, one dict a DOI; an unknown answer keeps what the last clear one said
  withdrawn  works whose every DOI is gone: their review links leave with the next Work Links run
  confirmed  works that also answered gone, on every DOI, in a run at least MIN_GAP_H hours after the first gone answer: they
             leave OpenAlex. A run with no clear answer never confirms, and never takes a confirmation back; a live answer does.
"""
from datetime import timedelta

MIN_GAP_H = 11  # the runs are 12 h apart
FIELDS = ("doi", "work_id", "is_ai", "status", "detail", "checked_at", "gone_since", "last_live_at", "work_withdrawn", "work_confirmed")


def next_state(prev, work, ai, answers, now):
    rows, by_work = {}, {}
    for doi, (status, detail) in answers.items():
        p = prev.get(doi) or {}
        r = {"doi": doi, "work_id": work[doi], "is_ai": doi in ai, "status": p.get("status") or "unknown", "detail": p.get("detail") or detail,
             "checked_at": p.get("checked_at"), "gone_since": p.get("gone_since"), "last_live_at": p.get("last_live_at")}
        if status != "unknown":
            r.update(status=status, detail=detail, checked_at=now)
            if status == "gone":
                r["gone_since"] = r["gone_since"] or now
            else:
                r.update(gone_since=None, last_live_at=now)
        rows[doi] = r
        by_work.setdefault(work[doi], []).append(doi)
    withdrawn = {w for w, ds in by_work.items() if all(rows[d]["status"] == "gone" for d in ds)}
    confirmed = {w for w in withdrawn
                 if any((prev.get(d) or {}).get("work_confirmed") for d in by_work[w])
                 or all(answers[d][0] == "gone" and rows[d]["gone_since"] <= now - timedelta(hours=MIN_GAP_H) for d in by_work[w])}
    for r in rows.values():
        r.update(work_withdrawn=r["work_id"] in withdrawn, work_confirmed=r["work_id"] in confirmed)
    return list(rows.values()), withdrawn, confirmed
