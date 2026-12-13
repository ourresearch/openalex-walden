"""RENIS (Argentina's national register of health research) -> one clinical-trials record.

`facts(raw)` reads one study's JSON row (harvest_renis.clean) and returns the facts dict of `registry_trial`, which
renders it. Stdlib only; runs on Spark workers. The registry's words stay in Spanish. The row is an open-data export
with few columns, so read its meaning before adding to it (the ministry's guide for registrants, September 2024:
https://sisa.msal.gov.ar/sisadoc/docs/050104/instructivo_renis_septiembre_2024.pdf):

- No registration date and no last update: the registry's site shows both, the export leaves them out. Both stay null;
  AÑO_RESOLUCION is the year of the ministry's decision and never stands in for one.
- No page per study: the site opens a study in place, so `landing_page_url` is the dataset's page.
- FECHA_INCORPORACION is the *estimated* date of the first participant in Argentina.
- The participant numbers are planned ones. For research that isn't a trial they may count samples or files, so
  `enrollment` is read for experimental studies only.
- Status: ministry-funded and observational studies are told to choose "Activo incorporando pacientes" whatever their
  state, so it means recruiting only for other experimental studies. "Suspendido" covers studies stopped for good,
  finished and running (against ClinicalTrials.gov: 43%, 33%, 14%, never suspended), so it gives no status.
  An open status goes stale and the file has no update date: of open trials started by 2021, 74% are over at
  ClinicalTrials.gov, so one that started over 5 years ago gives no status. `raw_status` always keeps the words.
- National: dates, status and size are Argentina's part unless the record itself shows there is no other part.
- Randomization and blinding are read from the title, the only place the export has them, and only where it says so.
"""
import datetime as dt
import json
import re
import unicodedata

import registry_trial as rt

PARSER_VERSION = "renis-1"
SOURCE_ID = "https://openalex.org/S7407161262"
SOURCE_NAME = "Registro Nacional de Investigaciones en Salud (RENIS)"
LANDING = "https://datos.salud.gob.ar/dataset/registro-nacional-de-investigaciones-en-salud-renis"

STUDY_TYPE = {"Experimental": "interventional", "Observacional": "observational"}
PHASE = {"Fase 0": [0], "Fase 1": [1], "Fase 1/2": [1, 2], "Fase 2": [2], "Fase 2/3": [2, 3], "Fase 3": [3],
         "Fase 4": [4], "No corresponde": []}
STATUS = {"Finalizado": "completed", "Activo no incorporando": "active-not-recruiting",
          "No iniciado aún": "not-yet-recruiting", "Activo incorporando pacientes": "recruiting", "Suspendido": None}
INTERVENTION = {"Medicamento": "drug", "Biológico/Vacunas": "biological", "Dispositivo": "device",
                "Comportamiento": "behavioral", "Procedimiento/Cirugía": "procedure",
                "Suplemento dietario": "dietary-supplement", "Radiación": "radiation", "Diagnóstico": "diagnostic-test",
                "Otro": "other", "Terapia génica o celular": None}   # gene or cell therapy: no single type
STALE = dt.timedelta(days=5 * 365)
MINISTRY = "Ministerio de Salud de Nacion"
# Groups whose categories name a field of work, not a condition, and categories that name normal function or no topic.
NO_CONDITION_GROUP = {"Salud pública", "Cirugía", "Rehabilitation y medicina física", "Medicina alternativa", "Anestesia"}
NO_CONDITION = re.compile(r"^(?:otras categorias no listadas|desarrollo y funcion|metabolismo normal|psicologia normal|"
                          r"fertilidad y fertilizacion|lactancia|atencion prenatal|atencion del parto|anticoncepcion)")
GENERIC = {"Estudios de infección y agentes infecciosos": "Infecciones", "Otras enfermedades infecciosas": "Infecciones",
           "Servicios de Salud y COVID-19": "COVID-19", "Determinantes Sociales de la Salud y COVID": "COVID-19"}

# --- numbers -------------------------------------------------------------------------------------------------------
NCT = r"NCT[\s:]*(?P<nct>\d{8})(?!\d)"
UTN = r"U1111[\s-]*(?P<u1>\d{4})[\s-]*(?P<u2>\d{4})(?!\d)"
EU = r"(?<!\d)(?P<e1>20\d{2})[\s-]{1,3}(?P<e2>\d{6})[\s-]{1,3}(?P<e3>\d{2})(?:[\s-]{1,3}(?P<e4>\d{2}))?(?!\d)"
NUMBER = re.compile("|".join((NCT, UTN, EU)), re.I)
LABEL = re.compile(r"\b(?:clinical ?trials(?:\.gov)?|ct\.gov|identifier|n[uú]mero|numer|number|no\.|n[°º]|eudra ?ct|"
                   r"eudract|eutdra|eu ?ct|euct|ctr|ue|eu|ema|who|utn|nct|ct|id|de|la|and|y|roche|\(|\))(?![\w-])|[#°º]", re.I)
IND = re.compile(r"\bp?(?:IND|PEI)(?=\d|\b)")   # the sponsor's file at the US or the German drugs agency
FILE_NUMBER = re.compile(r"^(?:expte|expediente|priisa|res(?:ol)?\b|disp|di-|ex-|if-|1-0?0?47-)|^\d{1,4}/\d{2,4}$", re.I)
PERSON_NUMBER = re.compile(r"^IN\d{6}$")   # RENIS's own number for a registered investigator
# A drug's or a virus's name, or a mistyped NCT number: not a protocol code.
COMPOUND = re.compile(r"^(?:MK-?\d{4}|PF-?\d{8}|JNJ-?\d{6,8}|LY-?\d{6,7}|RO-?\d{7}|BMS-?\d{6}|GSK-?\d{6,7}|BAY ?\d{2}-\d{4}|"
                      r"AMG ?\d{3}|ABT-?\d{3}|\d{2}F-.*|.*COVID-?19.*|.*CoV-?2|(?:NCT|CTN)\d+)$", re.I)
ACRONYM = re.compile(r"^[A-Za-z]{5,}[- ]?\d{1,3}$|^[A-Za-z]{3,}(?:-[A-Za-z]+)?[- ]?\d{1,2}$")   # KEYNOTE-689, BAX24
LILLY = re.compile(r"^[A-Z0-9]{3}-[A-Z]{2}-[A-Z0-9]{4}(?:/[A-Z0-9]{4})*$")
CODE = r"(?:[A-Z]{2,4} (?=\d))?[A-Za-z0-9]+(?:[-./][A-Za-z0-9]+)*"
STUDY_WORD = (r"(?:un |una |el |la )?(?:estudio|ensayo|fase|protocolo|programa|eficacia|seguridad|evaluaci|investigaci|"
              r"comparaci|extensi|seguimiento|study|a phase)")
CODE_FIRST = re.compile(r"^\W*(?:n[°º]\s*)?(?:pro+to+colo\s*(?:maestro\s*)?(?:n[°º.ro]*\s*)?:?\s*|estudio\s+(?=[A-Z]{2} \d))?(" + CODE +
                        r")(?:\s*\([a-z]\))?(?=\s*[:_]|\s*[-–—]\s|\.\s|\W*" + STUDY_WORD + ")", re.I)
CODE_LAST = re.compile(r"protocolo\s*(?:n[°º.ro]*\s*|n[uú]mero\s*)?:?\s*(" + CODE + r")\W*$", re.I)
CODE_LILLY = re.compile(r"^\W*(?:pro+to+colo\s*(?:n[°º.ro]*\s*)?:?\s*)?([A-Z0-9]{3}-[A-Z]{2}-[A-Z0-9]{4}(?:/[A-Z0-9]{4})*)(?![A-Za-z0-9])", re.I)
CODE_CLOSES = re.compile(r"\.\s+([A-Z]{1,6}-?\d{3,8}(?:-[A-Z0-9]+)*)\W*$")   # "... con asma. MO99999"
# Where a title turns to an earlier study that this one continues.
EARLIER = re.compile(r"\bque (?:participaron|completaron|finalizaron|fueron|recibieron)\b|(?<!seguido )\bde(?:l| un| una| los)? (?:estudio|ensayo|protocolo)|"
                     r"\b(?:estudio|ensayo)s? (?:clinicos? )?(?:original|principal|previ|madre|inicial|anterior)|\bparticipantes? (?:previamente|anteriormente)")
CONTINUES = re.compile(r"\broll-?over\b|\bestudio (?:abierto |clinico )?de (?:extension|continuacion|transferencia)|\bextension\b")
OWN_EXTENSION = re.compile(r"(?:\b(?:con|y|e|mas|seguid[oa] (?:de|por)|incluye|periodo|fase|etapa|parte) (?:de )?(?:un |una |su )?)"
                           r"(?:(?:periodo|fase|etapa|parte) (?:de )?)?extension(?: (?:abierta|de etiqueta abierta|en etiqueta abierta))?")


def fold(s):
    s = unicodedata.normalize("NFD", re.sub(r"\s+", " ", s or "").strip().lower())
    return "".join(c for c in s if not unicodedata.combining(c))


def is_code(v):
    """Reads as a sponsor's protocol code: letters with digits, or digits in groups ('2870-023')."""
    digits = sum(c.isdigit() for c in v)
    if LILLY.match(v):
        return True
    if not 5 <= len(v) <= 25 or digits < 2 or COMPOUND.match(v) or ACRONYM.match(v) or FILE_NUMBER.match(v):
        return False
    if re.fullmatch(r"(?:19|20)\d{2}(?:[-/.]\d{2,4})*|\d{1,2}[-/.]\d{1,2}[-/.]\d{2,4}", v):   # a year or a date
        return False
    return bool(re.search(r"[A-Za-z]", v) or re.fullmatch(r"\d{3,5}[-.]\d{2,4}", v))


def printed_numbers(value, trial):
    """[{id, type}] from REGISTRO_SECUNDARIO, which holds anything from one clean number to a labelled list. Registry
    numbers come out in their standard form; what is left is kept as printed. `trial`: regulated by ANMAT, where a code
    is the sponsor's protocol code."""
    s = re.sub(r"\s+", " ", str(value or "").replace("\xad", "-")).strip()
    if re.search(r"\bmadre\b", s, re.I):
        return [{"id": s, "type": None}]   # "NCT0... (estudio madre)": the parent trial's number, not this one's
    out = []
    for m in NUMBER.finditer(s):
        if m.group("nct"):
            out.append({"id": "NCT" + m.group("nct"), "type": None})
        elif m.group("u1"):
            out.append({"id": f"U1111-{m.group('u1')}-{m.group('u2')}", "type": "UTN"})
        else:
            n = "-".join(x for x in m.group("e1", "e2", "e3", "e4") if x)
            out.append({"id": n, "type": "CTIS" if m.group("e2")[0] == "5" else "EudraCT"})
    rest = NUMBER.sub(";", s) if out else s
    parts = [rest] if FILE_NUMBER.match(rest) or not trial else re.split(r"[;,/()\[\]]| and ", rest)
    for p in parts:
        kind = "IND" if IND.search(p) else None
        p = IND.sub(" ", p) if kind else p
        p = re.sub(r"^[\s:;,./=-]+|[\s:;,./=-]+$", "", LABEL.sub(" ", p) if trial else p)
        p = re.sub(r"\s+", " ", re.sub(r"(?<=[A-Za-z])- (?=\d)", "-", p))
        if sum(c.isdigit() for c in p) < 2 or not re.search(r"[1-9]", p) or PERSON_NUMBER.match(p):
            continue
        out.append({"id": p, "type": kind or ("protocol" if trial and is_code(p) else None)})
    return out


def continues(title):
    """The study follows on from another one (a blinded trial with its own open extension doesn't)."""
    t = OWN_EXTENSION.sub(" ", fold(title))
    return bool(CONTINUES.search(t) or EARLIER.search(t))


def title_codes(title):
    """The sponsor's protocol code where the title opens with it ("J2T-MC-KGCE: Estudio de fase 4 ...") or closes with
    it ("... Protocolo ABC-123"). A study that continues another may close with the other's code: not read there."""
    found = [CODE_LILLY.search(title) or CODE_FIRST.search(title)]
    if not continues(title):
        found += [CODE_LAST.search(title), CODE_CLOSES.search(title)]
    codes = dict.fromkeys(m.group(1) for m in found if m)
    return [c for c in codes if is_code(c) or (re.fullmatch(r"[1-9]\d{4,7}", c) and not re.match(r"(?:19|20)\d{4}$", c))]


# --- what only the title says ---------------------------------------------------------------------------------------
NOT_RANDOM = re.compile(r"\bno[ -]?(?:aleatori|randomi)")
RANDOM = re.compile(r"\b(?:aleatorizad|randomizad|randomized|aleatorizacion|asignacion aleatoria|asignad[oa]s al azar)|"
                    r"(?<!muestreo )(?<!muestra )\baleatori[oa]\b")
NOT_BLIND = re.compile(r"\bno[ -]?(?:ciego|cegado|enmascarado)")
BLIND = re.compile(r"\b(?:doble|triple|simple)[ -]*(?:ciego|enmascara|mascara)|\benmascaramiento (?:doble|triple|simple)|\bcieg[oa]\b|"
                   r"\benmascarad|\bcegad|\bdouble[ -]blind")
OPEN = re.compile(r"\betiqueta abierta\b|\babiert[oa]\b|\bopen[ -]label\b")


def design(title):
    """(randomized, is_masked) as the title words them, else None. A study that continues another often quotes the
    other's design, so its title is read only up to where it turns to that one."""
    t = OWN_EXTENSION.sub(" ", fold(title))   # "doble ciego, con una extensión abierta" is a blinded trial
    if CONTINUES.search(t) or EARLIER.search(t):
        t = EARLIER.split(t)[0]
    no, yes = bool(NOT_RANDOM.search(t)), bool(RANDOM.search(NOT_RANDOM.sub(" ", t)))
    randomized = None if no == yes else yes
    not_blind = bool(NOT_BLIND.search(t))
    blind = bool(BLIND.search(NOT_BLIND.sub(" ", t)))
    opened = not_blind or bool(OPEN.search(t))
    return randomized, (None if blind == opened else blind)


def count(v):
    return v if isinstance(v, int) and not isinstance(v, bool) and v > 0 else None


def is_national(r, title):
    """False only when the record shows Argentina is the whole study: as many participants planned worldwide as in
    Argentina, or 0 worldwide (what the guide asks of a study run only there), and no sign of another country."""
    here, world = count(r.get("PARTICIPANTES_ARGENTINA")), r.get("PARTICIPANTES_MUNDO")
    if not here or not (world == 0 or world == here) or here == 1:
        return True
    abroad = re.search(r"internacional|\bglobal\b|multinacional|mundial|multipais|latinoameric", fold(title))
    return bool(abroad or any(m.group("u1") or m.group("e1") for m in NUMBER.finditer(str(r.get("REGISTRO_SECUNDARIO") or ""))))


def condition(group, category):
    if not category or group in NO_CONDITION_GROUP or NO_CONDITION.match(fold(category)):
        return []
    if category in GENERIC:
        return [GENERIC[category]]
    return [f"Cáncer: {category}"] if group == "Cáncer" else [category]


def facts(raw):
    r = json.loads(raw)
    title = re.sub(r"\s+", " ", r.get("TITULO_COMPLETO_ENSAYO") or "").strip()
    study_type = STUDY_TYPE.get(r.get("TIPO_ESTUDIO"))
    trial = study_type == "interventional"
    regulated = r.get("TIPO_REGISTRO") == "Disposición ANMAT"
    ministry_funded = r.get("TIPO_REGISTRO") == "Resolución MSAL"
    words = r.get("ESTADO_RECLUTAMIENTO")
    status = STATUS.get(words)
    if status == "recruiting" and (not trial or ministry_funded):
        status = None
    if status in rt.OPEN_STATUSES and (r.get("FECHA_INCORPORACION") or "9") < (dt.date.today() - STALE).isoformat():
        status = None
    here, world = count(r.get("PARTICIPANTES_ARGENTINA")), count(r.get("PARTICIPANTES_MUNDO"))
    enrollment = None if not trial or (here and world and world < here) else here   # fewer worldwide than here: a typo
    randomized, masked = design(title) if trial else (None, None)
    number = f"IS{int(r['ID_RENIS']):06d}"
    secondary = printed_numbers(r.get("REGISTRO_SECUNDARIO"), regulated)
    if not ministry_funded:   # "MK 5909-005" in the title and "MK-5909-005" in the cell are one code
        bare = lambda v: re.sub(r"[^A-Z0-9]", "", v.upper())  # noqa: E731
        held = {bare(x["id"]) for x in secondary}
        secondary = [{"id": c, "type": "protocol"} for c in title_codes(title) if bare(c) not in held] + secondary
    lead, second = r.get("PATROCINADOR_PRINCIPAL"), r.get("PATROCINADOR_SECUNDARIO")
    return {
        "registry": "renis",
        "number": number,
        "landing_page_url": LANDING,
        "title": title,
        "source_id": SOURCE_ID,
        "source_name": SOURCE_NAME,
        "license": "cc-by",
        "scientific_title": title,
        "secondary": secondary,
        "study_type": study_type,
        "randomized": randomized,
        "phases": PHASE.get(r.get("FASE_INVESTIGACION_EXP"), []) if trial else [],
        "is_masked": masked,
        "status": status,
        "raw_status": words,
        "start": [r.get("FECHA_INCORPORACION"), True],
        "enrollment": enrollment,
        "enrollment_is_estimated": True if enrollment else None,
        "national": is_national(r, title),
        "sponsors": ([{"name": lead, "is_lead": True}] if lead else []) + ([{"name": second, "is_lead": False}] if second else []),
        # the ministry's resolution is the grant: only where the ministry is also the sponsor of record
        "funders": [MINISTRY] if ministry_funded and lead == MINISTRY else [],
        "countries": ["AR"] if here else [],
        "conditions": condition(r.get("CONDICION_SALUD"), r.get("CATEGORIA")),
        "interventions": [{"name": None, "type": INTERVENTION.get(r.get("TIPO_INTERVENCION"))}] if trial else [],
    }


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
