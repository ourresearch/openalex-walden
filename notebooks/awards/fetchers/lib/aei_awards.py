"""AEI (Agencia Estatal de Investigación, Spain) awarded grants from AEI's own finder, monthly. No key, no registration.

The finder (https://www.aei.gob.es/ayudas-concedidas/buscador-ayudas-concedidas) is a Drupal view with a "Descargar
archivo" link that exports the whole result of a search as CSV (semicolon-delimited, UTF-8 with BOM, quoted fields,
summaries with embedded line breaks). One GET per call year returns every award of that year:
  GET {FINDER}/download/{year}/All/All/All?gender=All&granted%5Bmin%5D=&granted%5Bmax%5D=
(the four path arguments are year, call, gender and region, as the finder's own link writes them). A search by reference
(`?code=2014`) is not used: it misses references without a 4-digit year (PTQ-09-02-02025; 2009: 6,667 rows by year,
5,463 by code, 11 Dec 2026). The years come from the finder's own year list, read at run time (2008-2026 on 11 Dec 2026).
robots.txt has no rule for /ayudas-concedidas/; AEI's legal notice allows reproduction that cites the origin, so every
row carries the finder's own link for its reference. One request at a time, PAGE_DELAY seconds apart, generic agent.

Columns: Año (the call year), Convocatoria, Referencia, Género, Área, Subárea, Título, C.I.F., Entidad, CC.AA., Provincia,
€ Conced. (Spanish number format, EUR), Resumen. Género (the PI's gender) is never read or written. The finder has no PI
name, no ORCID and no start or end date.
One row per reference. Collaborative calls (Retos Colaboración, Colaboración Público-Privada) list one CSV row per partner
entity under one reference (64 references, 2014-2026): they become one row, the entities with their own amounts, largest
first (then by tax id and name), the amount their sum, the first entity as the institution. The finder's own order means
nothing: two exports a day apart listed the same partners in another order (14 references, 12 Dec 2026). A title of "-" (personnel calls) is null.
Checks (each refuses the upload): the finder's year list is missing or short; a year's export is not CSV or its header
changed; a row has the wrong number of fields, another year than requested, no reference or an unreadable amount; a past
year has fewer rows than MIN_YEAR_ROWS; one reference appears in two years, or its rows disagree on title or call.
Only the two newest call years may be small or empty (AEI is still resolving them). award_fetch's shrink guard refuses an output smaller than the last one.
The parquet footer (key openalex.funder_total) records the CSV rows read per year and how many were folded into their
reference's row, for the gate.
"""
import csv
import io
import json
import re
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.parse import quote

import pyarrow as pa
import pyarrow.parquet as pq

from award_fetch import check_disk, download, http_session, run
from award_schemas import AEI_SCHEMA

FINDER = "https://www.aei.gob.es/ayudas-concedidas/buscador-ayudas-concedidas"
EXPORT = FINDER + "/download/{year}/All/All/All?gender=All&granted%5Bmin%5D=&granted%5Bmax%5D="
USER_AGENT = "Mozilla/5.0 (compatible; research-data-fetcher/1.0)"
PAGE_DELAY = 3.0             # seconds between requests (the brief's bound is 2 s; robots.txt sets no crawl-delay)
HEADER = ["Año", "Convocatoria", "Referencia", "Género", "Área", "Subárea", "Título", "C.I.F.", "Entidad", "CC.AA.",
          "Provincia", "€ Conced.", "Resumen"]
MIN_YEARS = 15               # the finder listed 19 call years (2008-2026) on 11 Dec 2026
MIN_YEAR_ROWS = 3000         # smallest settled year 2008-2025: ~4,550 rows (2008), 11 Dec 2026
OPEN_YEARS = 2               # the newest call years, still being resolved (2026: 261 rows on 11 Dec 2026)
MAX_EXPORT_BYTES = 256 * 1024 ** 2   # the largest year (2021) was 24 MB
AMOUNT = re.compile(r"^\d{1,3}(?:\.\d{3})*(?:,\d{1,2})?$")
SPACE = re.compile(r"[ \t\u00a0]+")
_NULLISH = {"", "-", "--", "n/a", "na", "nan", "none"}


class _YearOptions(HTMLParser):
    """The <option> values of the finder's <select name="year">."""

    def __init__(self):
        super().__init__()
        self.inside, self.years = False, []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "select":
            self.inside = attrs.get("name") == "year"
        elif tag == "option" and self.inside and re.fullmatch(r"(19|20)\d{2}", attrs.get("value") or ""):
            self.years.append(int(attrs["value"]))

    def handle_endtag(self, tag):
        if tag == "select":
            self.inside = False


def finder_years(html):
    parser = _YearOptions()
    parser.feed(html)
    years = sorted(set(parser.years))
    if len(years) < MIN_YEARS:
        raise ValueError(f"AEI finder lists {len(years)} call years (< {MIN_YEARS}); refusing a partial harvest")
    return years


def clean(value):
    """Trim; collapse runs of spaces inside a line; keep the summary's line breaks (CRLF -> LF); null for '-' and blanks."""
    if value is None:
        return None
    lines = [SPACE.sub(" ", line).strip() for line in str(value).replace("\r\n", "\n").replace("\r", "\n").split("\n")]
    text = "\n".join(lines).strip()
    return None if text.lower() in _NULLISH else text


def amount_eur(value):
    text = (value or "").strip()
    if not AMOUNT.match(text):
        raise ValueError(f"unreadable amount {value!r}")
    return float(text.replace(".", "").replace(",", "."))


def landing_page(reference):
    return f"{FINDER}?code={quote(reference, safe='')}"


def read_year(text, year):
    """One year's export -> its CSV rows as dicts (Género dropped)."""
    if text.startswith("\ufeff"):
        text = text[1:]
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=";", strict=True)   # an unterminated quote raises
    header = next(reader, None)
    if header != HEADER:
        raise ValueError(f"AEI {year}: export header changed: {header}")
    rows = []
    for n, fields in enumerate(reader, start=2):
        if not fields:            # a blank line between or after records
            continue
        if len(fields) != len(HEADER):
            raise ValueError(f"AEI {year}: CSV record {n} has {len(fields)} fields, expected {len(HEADER)}")
        record = dict(zip(HEADER, fields))
        reference = (record["Referencia"] or "").strip()
        if not reference:
            raise ValueError(f"AEI {year}: CSV record {n} has no reference")
        if record["Año"].strip() != str(year):
            raise ValueError(f"AEI {year}: {reference} is listed under call year {record['Año']!r}")
        rows.append({
            "reference": reference, "call_year": str(year), "call": clean(record["Convocatoria"]),
            "area": clean(record["Área"]), "subarea": clean(record["Subárea"]), "title": clean(record["Título"]),
            "entity_cif": clean(record["C.I.F."]), "entity_name": clean(record["Entidad"]),
            "region": clean(record["CC.AA."]), "province": clean(record["Provincia"]),
            "amount": amount_eur(record["€ Conced."]), "summary": clean(record["Resumen"]),
        })
    return rows


def aggregate(rows, stamp):
    """CSV rows -> one row per reference, sorted by reference; partners by amount, largest first, then tax id, name, region
    and province; the same partner at the same amount listed twice counts once."""
    groups = {}
    for row in rows:
        groups.setdefault(row["reference"], []).append(row)
    out = []
    for reference in sorted(groups):
        ordered = sorted(groups[reference], key=lambda r: (-r["amount"], r["entity_cif"] or "", r["entity_name"] or "",
                                                           r["region"] or "", r["province"] or ""))
        for column in ("call_year", "call", "title"):   # every row, repeats included, must agree
            values = {r[column] for r in ordered}
            if len(values) > 1:
                raise ValueError(f"AEI {reference}: its rows disagree on {column}: {sorted(map(str, values))}")
        group, kept = [], set()
        for r in ordered:   # the same partner at the same amount twice is a repeat (2014: 7 references), not a top-up
            if (r["entity_cif"], r["entity_name"], r["amount"]) not in kept:
                kept.add((r["entity_cif"], r["entity_name"], r["amount"]))
                group.append(r)
        first = lambda column: next((r[column] for r in group if r[column] is not None), None)
        lead = group[0]
        out.append({
            "reference": reference, "call_year": lead["call_year"], "call": lead["call"],
            "area": first("area"), "subarea": first("subarea"), "title": lead["title"], "summary": first("summary"),
            "entity_cif": lead["entity_cif"], "entity_name": lead["entity_name"],
            "region": lead["region"], "province": lead["province"],
            "amount": round(sum(r["amount"] for r in group), 2), "currency": "EUR",
            "entities": [{"cif": r["entity_cif"], "name": r["entity_name"], "region": r["region"],
                          "province": r["province"], "amount": r["amount"]} for r in group],
            "n_entities": len(group), "landing_page_url": landing_page(reference), "ingested_at": stamp,
        })
    return out


def fetch_text(session, url, path):
    download(session, url, path)
    if path.stat().st_size > MAX_EXPORT_BYTES:
        raise ValueError(f"{url}: export larger than {MAX_EXPORT_BYTES} bytes")
    with path.open("rb") as handle:
        data = handle.read()
    path.unlink()
    return data.decode("utf-8")


def build(directory):
    output = directory / "aei_finder.parquet"
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%d %H:%M:%S")
    rows, per_year = [], {}
    with http_session() as session:
        session.headers["User-Agent"] = USER_AGENT
        years = finder_years(fetch_text(session, FINDER, directory / "finder.html"))
        open_years = set(years[-OPEN_YEARS:])   # AEI resolves a call over ~2 years: the newest call years may still be small
        for year in years:
            time.sleep(PAGE_DELAY)
            check_disk(directory)
            text = fetch_text(session, EXPORT.format(year=year), directory / f"aei_{year}.csv")
            body = text.lstrip("\ufeff").strip()
            if year in open_years and (not body or body == ";".join(HEADER)):   # AEI's empty export: the BOM alone
                print(f"AEI {year}: newest call year has no export rows yet; 0 rows", flush=True)
                per_year[str(year)] = 0
                continue
            if body.startswith("<"):
                raise ValueError(f"AEI {year}: export answered HTML, not CSV")
            year_rows = read_year(text, year)
            per_year[str(year)] = len(year_rows)
            print(f"AEI {year}: {len(year_rows)} rows", flush=True)
            if year not in open_years and len(year_rows) < MIN_YEAR_ROWS:
                raise ValueError(f"AEI {year}: {len(year_rows)} rows in a settled call year (< {MIN_YEAR_ROWS}); refusing upload")
            rows.extend(year_rows)
    seen = {}
    for row in rows:
        if seen.setdefault(row["reference"], row["call_year"]) != row["call_year"]:
            raise ValueError(f"AEI {row['reference']}: listed in call years {seen[row['reference']]} and {row['call_year']}")
    awards = aggregate(rows, stamp)
    schema = AEI_SCHEMA.with_metadata({"openalex.funder_total": json.dumps(   # the gate compares rows with it
        {"measure": "CSV rows in the AEI finder's per-call-year exports, before folding partner rows into their reference",
         "value": len(rows),
         "folded": {"a collaborative reference's other partner rows and repeated rows, merged into the reference's row":
                    len(rows) - len(awards)},
         "rows_by_call_year": per_year})})
    pq.write_table(pa.Table.from_pylist(awards, schema=schema), output)
    print(f"AEI: {len(rows)} CSV rows from call years {years[0]}-{years[-1]} -> {len(awards)} awards", flush=True)
    return output


def main(target=None):
    # Ceiling on new grants per monthly run: AEI's largest call year is 9,679 grants (2021).
    run("aei_finder", build, AEI_SCHEMA, target, ids=("reference",), max_new=10000)


if __name__ == "__main__":
    main()
