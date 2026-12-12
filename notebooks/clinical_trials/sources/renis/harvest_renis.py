"""Harvest RENIS, Argentina's national register of health research (Ministerio de Salud), from its open-data file: one
bronze row per study of people.

The ministry publishes RENIS as one Excel file, two or three times a year, on its open-data portal
(https://datos.salud.gob.ar/dataset/registro-nacional-de-investigaciones-en-salud-renis, "Licencia: Creative Commons
Attribution 4.0"). A harvest is two requests: the dataset page, to find the newest file, then the file. The portal's
robots.txt asks for 10 seconds between requests and closes its API, so neither the API nor anything else is called.
Every run stops if the page no longer states the licence, if the file has lost rows or a column we read, or if a cell
can't be read: it never returns part of a file.

What becomes a row (`scope()`): RENIS lists all health research, also laboratory work, mosquito surveys and drug-price
studies. A row is a study the ministry has admitted ("HABILITADO"; the others await its review) that is
- a pharmacology trial regulated by ANMAT, the medicines agency, or
- an experimental study with a trial phase, or one citing a ClinicalTrials.gov number
  (a study whose title alone names people waits for TITLE_RULE),
and neither basic science, staff training, a review or costing, nor about animals or cells. `SCOPE` counts every row by its reason.

What is stored (`clean()`): only the columns in KEEP. The file names each study's contact person with an email
address (RESPONSABLE_REGISTRO, MAIL), dropped before a row exists, with the two prose columns. A column nobody has
read yet is dropped and counted in DROPPED_UNKNOWN. Emails and phone numbers typed into the kept text are cut.
"""
import collections
import datetime as dt
import html
import io
import json
import re
import tempfile
import time
import unicodedata
import xml.etree.ElementTree as ET
import zipfile

DATASET = "https://datos.salud.gob.ar/dataset/registro-nacional-de-investigaciones-en-salud-renis"
LICENCE = "Creative Commons Attribution 4.0"
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
PAUSE = 10.0                  # seconds between requests: the portal's robots.txt Crawl-Delay
MAX_FILE = 50_000_000         # bytes; the August 2026 file is 2.4 MB
MAX_PART = 200_000_000        # bytes of one unzipped part; the largest is 5 MB
MIN_ROWS = 5000               # the file only grows (5,110 studies in August 2026): fewer is a truncated file
KEEP = ("ID_RENIS", "PATROCINADOR_PRINCIPAL", "PATROCINADOR_SECUNDARIO", "TITULO_COMPLETO_ENSAYO", "TIPO_ESTUDIO",
        "PROPOSITO_EXP", "TIPO_INTERVENCION", "TIPO_OBJETIVO", "PROPOSITO_OBSERVACIONAL", "FECHA_INCORPORACION",
        "PARTICIPANTES_ARGENTINA", "PARTICIPANTES_MUNDO", "FASE_INVESTIGACION_EXP", "TIPO_REGISTRO",
        "REGISTRO_SECUNDARIO", "AÑO_RESOLUCION", "ESTADO_RECLUTAMIENTO", "SITUACION_REGISTRO", "CONDICION_SALUD",
        "CATEGORIA")
NEVER = ("RESPONSABLE_REGISTRO", "MAIL",                                  # a person and their email address
         "TIPO_INTERVENCION_DESCRIPCION", "OBSERVACIONES_RESULTADOS")     # prose
MONTHS = {m: i for i, m in enumerate(("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
                                      "septiembre", "octubre", "noviembre", "diciembre"), 1)}
MONTHS["setiembre"] = 9
DROPPED_UNKNOWN = collections.Counter()
SCOPE = collections.Counter()
EMAIL = re.compile(r"[\w.+-]+\s?@\s?[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")
PHONE = re.compile(r"\b(?:tel(?:[eé]fono)?s?|cel(?:ular)?|fax|whatsapp)\b\.?\s*:?\s*[+(]?\d[\d\s().-]{6,}\d"
                   r"|\+\d{1,3}[\s.-]?\(?\d[\d\s().-]{6,}\d", re.I)
NCT = re.compile(r"NCT\s*\d{8}", re.I)

# Words in a title (lower case, no accents) that say the study is of people. These studies stay out (about 1,090): of 60
# read by hand about 5 were health-services research, and the rule must be right on 98% of a sample first (#3265).
TITLE_RULE = False
PEOPLE = re.compile(
    r"\b(?:pacientes?|personas?|personal de (?:la )?salud|nin[oae]s?|ninez|infancias?|adolescen\w+|adult[oae]s?|"
    r"mujer(?:es)?|varon(?:es)?|hombres?|embaraz\w+|gestantes?|puerper\w+|madres|padres|neonat\w+|recien nacid\w+|"
    r"lactantes?|bebes?|prematur[oa]s|voluntari[oa]s|sujetos|participantes|trabajador\w+|estudiantes|alumn[oa]s|"
    r"docentes|enfermer[oa]s|profesionales|cuidador\w+|usuari[oa]s|familias|familiares|jovenes|ancian\w+|escolares|"
    r"pediatric[oa]s?|infantil(?:es)?|individuos|internad[oa]s|hospitalizad[oa]s|donantes|residentes|habitantes|"
    r"migrantes|victimas|consumidor\w+|hogares|menores de|poblacion \w+|"
    r"mortalidad|muertes|morbimortalidad|morbilidad|partos?|lactancia|suicidi\w+|tabaquismo|cesacion|discapacidad|"
    r"consumo de (?:alcohol|tabaco|drogas|sustancias)|internaciones|hospitalizaciones|prevalencia|seroprevalencia|"
    r"factores de riesgo|factores pronosticos|estado nutricional|calidad de vida|supervivencia|sobrevida|"
    r"ensayos? clinicos?|estudios? clinicos?|cohortes?|series? de casos|casos y controles)\b")
# Words that say it is of cells, animals or insects: they win over PEOPLE ("in vitro ... from patients").
NOT_PEOPLE = re.compile(
    r"\bin vitro\b|\bin silico\b|\blineas? celular|\bcelulas? (?:\w+ )?(?:tumoral|neoplas)|\bcelulas? (?:\w+ )?de cancer|"
    r"\bmurin|\braton|\bratas?\b|\bmodelos? (?:animal|experimental|preclinic|celular|3d)|\bxenoinjert|"
    r"\bcultivos? (?:celular|primari)|\bmosquito|\baedes\b|\btriatom|\bvinchuca|\banopheles\b|\blutzomyia\b|\bflebotom|"
    r"\broedores\b|\bcanin[oa]s?\b|\bperros?\b|\bfelin|\bbovin|\bporcin|\bgarrapata|\bveterinari|\bcabras\b|\bgallinas\b|"
    r"\bcorderos\b|\bovin[oa]s\b|\bpeces\b|\babejas\b|\bmurcielago")

# Work on papers, prices or programs, whoever it is about.
NOT_A_STUDY = re.compile(r"\brevision(?:es)? sistematica|\bmeta-?analisis|\bcosto[ -]*(?:efectividad|utilidad|beneficio)|"
                         r"\bimpacto presupuestario|\bevaluacion economica|\bsoftware\b")


def fold(s):
    s = unicodedata.normalize("NFD", re.sub(r"\s+", " ", s or "").strip().lower())
    return "".join(c for c in s if not unicodedata.combining(c))


def scope(row):
    """Why a study is in ('in: ...') or out ('out: ...')."""
    if row.get("SITUACION_REGISTRO") != "HABILITADO":
        return f"out: {row.get('SITUACION_REGISTRO')}"
    if row.get("TIPO_REGISTRO") == "Disposición ANMAT":
        return "in: ANMAT trial"
    purposes = {row.get("PROPOSITO_EXP"), row.get("PROPOSITO_OBSERVACIONAL")}
    if "Ciencias básicas" in purposes:
        return "out: basic science"
    if "Formación RRHH" in purposes:
        return "out: staff training"
    title = fold(row.get("TITULO_COMPLETO_ENSAYO"))
    if NOT_PEOPLE.search(title):
        return "out: cells or animals"
    if row.get("TIPO_ESTUDIO") == "Experimental" and (row.get("FASE_INVESTIGACION_EXP") or "").startswith("Fase "):
        return "in: has a phase"
    if NCT.search(str(row.get("REGISTRO_SECUNDARIO") or "")):
        return "in: cites ClinicalTrials.gov"
    if NOT_A_STUDY.search(title):
        return "out: review, costing or software"
    if PEOPLE.search(title):
        return "in: title names people" if TITLE_RULE else "out: only the title names people"
    return "out: title names no people"


# The portal sends its own certificate without the one that links it to a trusted root, so Python can't verify it. This is
# that public certificate (Sectigo Public Server Authentication CA DV R36, valid to March 2036, sha256 8C:54:C3:34:B6:6B:
# A4:E4:26:77:2A:F4:A3:F9:13:6C:19:A1:AE:C7:29:FD:B2:8C:53:5C:07:A5:A4:EF:22:E0), from the address the portal's own
# certificate names, checked against the root in `certifi`. Verification stays on. If the portal changes its certificate's
# issuer, requests fail with a certificate error: replace this, never switch verification off.
INTERMEDIATE = """-----BEGIN CERTIFICATE-----
MIIGTDCCBDSgAwIBAgIQOXpmzCdWNi4NqofKbqvjsTANBgkqhkiG9w0BAQwFADBf
MQswCQYDVQQGEwJHQjEYMBYGA1UEChMPU2VjdGlnbyBMaW1pdGVkMTYwNAYDVQQD
Ey1TZWN0aWdvIFB1YmxpYyBTZXJ2ZXIgQXV0aGVudGljYXRpb24gUm9vdCBSNDYw
HhcNMjEwMzIyMDAwMDAwWhcNMzYwMzIxMjM1OTU5WjBgMQswCQYDVQQGEwJHQjEY
MBYGA1UEChMPU2VjdGlnbyBMaW1pdGVkMTcwNQYDVQQDEy5TZWN0aWdvIFB1Ymxp
YyBTZXJ2ZXIgQXV0aGVudGljYXRpb24gQ0EgRFYgUjM2MIIBojANBgkqhkiG9w0B
AQEFAAOCAY8AMIIBigKCAYEAljZf2HIz7+SPUPQCQObZYcrxLTHYdf1ZtMRe7Yeq
RPSwygz16qJ9cAWtWNTcuICc++p8Dct7zNGxCpqmEtqifO7NvuB5dEVexXn9RFFH
12Hm+NtPRQgXIFjx6MSJcNWuVO3XGE57L1mHlcQYj+g4hny90aFh2SCZCDEVkAja
EMMfYPKuCjHuuF+bzHFb/9gV8P9+ekcHENF2nR1efGWSKwnfG5RawlkaQDpRtZTm
M64TIsv/r7cyFO4nSjs1jLdXYdz5q3a4L0NoabZfbdxVb+CUEHfB0bpulZQtH1Rv
38e/lIdP7OTTIlZh6OYL6NhxP8So0/sht/4J9mqIGxRFc0/pC8suja+wcIUna0HB
pXKfXTKpzgis+zmXDL06ASJf5E4A2/m+Hp6b84sfPAwQ766rI65mh50S0Di9E3Pn
2WcaJc+PILsBmYpgtmgWTR9eV9otfKRUBfzHUHcVgarub/XluEpRlTtZudU5xbFN
xx/DgMrXLUAPaI60fZ6wA+PTAgMBAAGjggGBMIIBfTAfBgNVHSMEGDAWgBRWc1hk
lfmSGrASKgRieaFAFYghSTAdBgNVHQ4EFgQUaMASFhgOr872h6YyV6NGUV3LBycw
DgYDVR0PAQH/BAQDAgGGMBIGA1UdEwEB/wQIMAYBAf8CAQAwHQYDVR0lBBYwFAYI
KwYBBQUHAwEGCCsGAQUFBwMCMBsGA1UdIAQUMBIwBgYEVR0gADAIBgZngQwBAgEw
VAYDVR0fBE0wSzBJoEegRYZDaHR0cDovL2NybC5zZWN0aWdvLmNvbS9TZWN0aWdv
UHVibGljU2VydmVyQXV0aGVudGljYXRpb25Sb290UjQ2LmNybDCBhAYIKwYBBQUH
AQEEeDB2ME8GCCsGAQUFBzAChkNodHRwOi8vY3J0LnNlY3RpZ28uY29tL1NlY3Rp
Z29QdWJsaWNTZXJ2ZXJBdXRoZW50aWNhdGlvblJvb3RSNDYucDdjMCMGCCsGAQUF
BzABhhdodHRwOi8vb2NzcC5zZWN0aWdvLmNvbTANBgkqhkiG9w0BAQwFAAOCAgEA
YtOC9Fy+TqECFw40IospI92kLGgoSZGPOSQXMBqmsGWZUQ7rux7cj1du6d9rD6C8
ze1B2eQjkrGkIL/OF1s7vSmgYVafsRoZd/IHUrkoQvX8FZwUsmPu7amgBfaY3g+d
q1x0jNGKb6I6Bzdl6LgMD9qxp+3i7GQOnd9J8LFSietY6Z4jUBzVoOoz8iAU84OF
h2HhAuiPw1ai0VnY38RTI+8kepGWVfGxfBWzwH9uIjeooIeaosVFvE8cmYUB4TSH
5dUyD0jHct2+8ceKEtIoFU/FfHq/mDaVnvcDCZXtIgitdMFQdMZaVehmObyhRdDD
4NQCs0gaI9AAgFj4L9QtkARzhQLNyRf87Kln+YU0lgCGr9HLg3rGO8q+Y4ppLsOd
unQZ6ZxPNGIfOApbPVf5hCe58EZwiWdHIMn9lPP6+F404y8NNugbQixBber+x536
WrZhFZLjEkhp7fFXf9r32rNPfb74X/U90Bdy4lzp3+X1ukh1BuMxA/EEhDoTOS3l
7ABvc7BYSQubQ2490OcdkIzUh3ZwDrakMVrbaTxUM2p24N6dB+ns2zptWCva6jzW
r8IWKIMxzxLPv5Kt3ePKcUdvkBU/smqujSczTzzSjIoR5QqQA6lN1ZRSnuHIWCvh
JEltkYnTAH41QJ6SAWO66GrrUESwN/cgZzL4JLEqz1Y=
-----END CERTIFICATE-----
"""
_BUNDLE = []


def ca_bundle():
    """Path of the usual trusted roots plus INTERMEDIATE."""
    if not _BUNDLE:
        import certifi
        with open(certifi.where()) as roots, tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as f:
            f.write(roots.read() + "\n" + INTERMEDIATE)
        _BUNDLE.append(f.name)
    return _BUNDLE[0]


def get(url, limit=MAX_FILE, tries=5, log=print):
    """(body, headers) of one page or file. Retries with backoff; any answer but 200 is a failure."""
    import requests
    for i in range(tries):
        try:
            with requests.get(url, headers={"User-Agent": UA}, timeout=(30, 300), stream=True,
                              verify=ca_bundle()) as r:
                if r.status_code in (401, 403, 451):
                    raise PermissionError(f"RENIS portal refuses us ({r.status_code}): {url}")
                r.raise_for_status()
                buf = io.BytesIO()
                for chunk in r.iter_content(1 << 16):
                    buf.write(chunk)
                    if buf.tell() > limit:
                        raise ValueError(f"over {limit} bytes: {url}")
                return buf.getvalue(), dict(r.headers)
        except (PermissionError, ValueError, requests.exceptions.SSLError):   # trying again is no answer to these
            raise
        except Exception as e:
            log(f"  retry {i + 1} for {url}: {e}")
            time.sleep(PAUSE * (i + 1))
    raise RuntimeError(f"RENIS portal failed after {tries} tries: {url}")


def newest(page):
    """(year, month, url) of the newest Excel file on the dataset page, by the month and year in its title: the file
    names follow no pattern and the page's order isn't promised."""
    if LICENCE not in page:
        raise RuntimeError(f"the dataset page no longer says {LICENCE!r}: read the licence before harvesting again")
    found = []
    for block in page.split('<div class="pkg-container">')[1:]:
        link = re.search(r'href="(https://datos\.salud\.gob\.ar/dataset/[^"/]+/resource/[^"/]+/download/[^"]+)"', block)
        title = re.search(r"<h3>(.*?)</h3>", block, re.S)
        when = re.search(r"([a-z]+)\s+(?:de\s+)?(\d{4})\s*$", fold(html.unescape(title.group(1)))) if title else None
        if link and when and when.group(1) in MONTHS:
            found.append((int(when.group(2)), MONTHS[when.group(1)], html.unescape(link.group(1))))
    if not found:
        raise RuntimeError("no dated file on the dataset page: its layout changed")
    best = max(found)
    if not best[2].lower().endswith(".xlsx"):
        raise RuntimeError(f"the newest file isn't .xlsx: {best[2]}")
    return best


def _part(z, name):
    if z.getinfo(name).file_size > MAX_PART:
        raise ValueError(f"{name} unzips to {z.getinfo(name).file_size} bytes")
    data = z.read(name)
    if b"<!DOCTYPE" in data or b"<!ENTITY" in data:   # no real workbook has one; it is how XML bombs are made
        raise ValueError(f"{name} declares a document type")
    return data


def _col(ref):
    n = 0
    for c in re.match(r"[A-Z]+", ref).group(0):
        n = n * 26 + ord(c) - 64
    return n - 1


def rows(data):
    """Every study in the workbook's first sheet as {COLUMN: value}: text trimmed, numbers as int, empty as None, dates
    as 'YYYY-MM-DD'. Stdlib only: an .xlsx is a zip of XML."""
    S = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    R = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        book = ET.fromstring(_part(z, "xl/workbook.xml"))
        pr = book.find(S + "workbookPr")
        if pr is not None and pr.get("date1904") in ("1", "true"):
            raise ValueError("the workbook counts dates from 1904")
        rid = book.find(f"{S}sheets/{S}sheet").get(R + "id")
        target = next(r.get("Target") for r in ET.fromstring(_part(z, "xl/_rels/workbook.xml.rels")) if r.get("Id") == rid)
        sheet = target.lstrip("/") if target.startswith("/") else "xl/" + target
        text = lambda el: re.sub(r"_x000D_", " ", "".join(t.text or "" for t in el.iter(S + "t")))  # noqa: E731
        strings = [text(si) for si in ET.fromstring(_part(z, "xl/sharedStrings.xml")).iter(S + "si")]
        root = ET.fromstring(_part(z, sheet))
    stated = root.find(S + "dimension")
    header, out = None, []
    for row in root.iter(S + "row"):
        cells = {}
        for c in row.iter(S + "c"):
            kind, v = c.get("t"), c.find(S + "v")
            if kind == "inlineStr":
                val = text(c)
            elif v is None or v.text is None:
                continue
            elif kind == "s":
                val = strings[int(v.text)]
            elif kind == "str":
                val = v.text
            elif kind in (None, "n"):
                val = float(v.text)
                val = int(val) if val == int(val) else val
            else:
                raise ValueError(f"cell {c.get('r')} of kind {kind!r}")   # an error cell (#N/A) or a true/false
            if isinstance(val, str):
                val = re.sub(r"[ \t\r\n\xa0]+", " ", val).strip() or None
            if val is not None:
                cells[_col(c.get("r"))] = val
        if header is None:
            header = {i: str(name).upper() for i, name in cells.items()}
            missing = [k for k in KEEP if k not in header.values()]
            if missing:
                raise ValueError(f"the file has no column {missing}")
            continue
        if cells:
            rec = {header[i]: v for i, v in cells.items() if i in header}
            if isinstance(rec.get("FECHA_INCORPORACION"), int):   # Excel counts days from 30 December 1899
                rec["FECHA_INCORPORACION"] = (dt.date(1899, 12, 30) + dt.timedelta(rec["FECHA_INCORPORACION"])).isoformat()
            out.append(rec)
    last = re.search(r":[A-Z]+(\d+)$", stated.get("ref") or "") if stated is not None else None
    if last and int(last.group(1)) - 1 != len(out):
        raise ValueError(f"read {len(out)} studies, the sheet says it holds {int(last.group(1)) - 1}")
    return out


def scrub(v):
    return v if not isinstance(v, str) else re.sub(r" {2,}", " ", PHONE.sub("", EMAIL.sub("", v))).strip() or None


def clean(rec):
    """The kept columns of one study, with emails and phone numbers cut from their text."""
    for k in rec:
        if k not in KEEP and k not in NEVER:
            DROPPED_UNKNOWN[k] += 1
    return {k: v for k, v in ((k, scrub(rec.get(k))) for k in KEEP) if v is not None}


def number(rec):
    """The registry's printed number: RENIS's site shows study 3519 as IS003519."""
    n = rec.get("ID_RENIS")
    if not isinstance(n, int) or not 0 < n < 1_000_000:
        raise ValueError(f"bad ID_RENIS {n!r}")
    return f"IS{n:06d}"


def to_rows(data, version=None, min_rows=MIN_ROWS, log=print):
    """Bronze rows of every study in scope in one Excel file."""
    SCOPE.clear()
    DROPPED_UNKNOWN.clear()
    recs = rows(data)
    if len(recs) < min_rows:
        raise ValueError(f"the file holds {len(recs)} studies, fewer than {min_rows}")
    out, seen = [], set()
    for rec in recs:
        n, why = number(rec), scope(rec)
        if n in seen:
            raise ValueError(f"{n} is in the file twice")
        seen.add(n)
        SCOPE[why] += 1
        if why.startswith("in:"):
            out.append({"registration_number": n, "raw_format": "json",
                        "raw": json.dumps(clean(rec), ensure_ascii=False, sort_keys=True),
                        "registry_last_updated": None,   # the file gives no date per study
                        "registry_version": version, "rights": "cc-by"})
    log(f"RENIS {version}: {len(recs)} studies in the file, {len(out)} of people; " + ", ".join(
        f"{k} {v}" for k, v in sorted(SCOPE.items())))
    return out


_LOADED = []   # one download a run, shared by expected() and harvest()


def _load(log=print):
    if not _LOADED:
        page = get(DATASET, limit=5_000_000, log=log)[0].decode("utf-8")
        year, month, url = newest(page)
        log(f"RENIS file of {year}-{month:02d}: {url}")
        time.sleep(PAUSE)
        _LOADED.append(to_rows(get(url, log=log)[0], f"{year}-{month:02d}", log=log))
    return _LOADED[0]


def expected(log=print):
    """Studies of people in the newest file, after checking that every row the sheet announces was read."""
    return len(_load(log))


def harvest(log=print):
    yield from _load(log)
