"""Offline tests for the RENIS harvester and parser (oxjob #3265), on made-up studies."""
import datetime as dt
import io
import json
import os
import sys
import zipfile
from xml.sax.saxutils import escape

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CT = os.path.join(HERE, "..", "..", "..")
for path in (os.path.dirname(HERE), os.path.join(CT, "sources", "common"), os.path.join(CT, "trial_build", "lib")):
    sys.path.insert(0, path)
import harvest_renis as h  # noqa: E402
import parse_renis as p  # noqa: E402

TODAY = dt.date(2026, 12, 12)
TRIAL = {
    "ID_RENIS": 99001, "PATROCINADOR_PRINCIPAL": "Laboratorio Ejemplo S.A.", "PATROCINADOR_SECUNDARIO": None,
    "TITULO_COMPLETO_ENSAYO": "ABC-123-301: Estudio de fase 3, aleatorizado, doble ciego, de ejemplumab en adultos con asma",
    "TIPO_ESTUDIO": "Experimental", "TIPO_INTERVENCION_DESCRIPCION": "Texto largo.", "PROPOSITO_EXP": "Tratamiento",
    "TIPO_INTERVENCION": "Medicamento", "TIPO_OBJETIVO": "Eficacia/Seguridad", "PROPOSITO_OBSERVACIONAL": None,
    "FECHA_INCORPORACION": "2024-03-05", "PARTICIPANTES_ARGENTINA": 40, "PARTICIPANTES_MUNDO": 900,
    "FASE_INVESTIGACION_EXP": "Fase 3", "OBSERVACIONES_RESULTADOS": "Más texto.", "RESPONSABLE_REGISTRO": "Ada Muestra",
    "MAIL": "ada.muestra@example.org", "TIPO_REGISTRO": "Disposición ANMAT", "REGISTRO_SECUNDARIO": "NCT09999999",
    "AÑO_RESOLUCION": 2024, "ESTADO_RECLUTAMIENTO": "Activo incorporando pacientes", "SITUACION_REGISTRO": "HABILITADO",
    "CONDICION_SALUD": "Respiratorio", "CATEGORIA": "Asma"}
SURVEY = {
    "ID_RENIS": 7, "PATROCINADOR_PRINCIPAL": "Ministerio de Salud de Nacion", "TIPO_ESTUDIO": "Observacional",
    "TITULO_COMPLETO_ENSAYO": "Lactancia materna en un hospital de ejemplo", "PROPOSITO_OBSERVACIONAL": "Otro",
    "FECHA_INCORPORACION": "2019-06-01", "PARTICIPANTES_ARGENTINA": 200, "PARTICIPANTES_MUNDO": 0,
    "TIPO_REGISTRO": "Resolución MSAL", "AÑO_RESOLUCION": 2019, "ESTADO_RECLUTAMIENTO": "Activo incorporando pacientes",
    "SITUACION_REGISTRO": "HABILITADO", "CONDICION_SALUD": "Salud pública", "CATEGORIA": "Epidemiología"}


def study(base=TRIAL, **kw):
    return {**base, **kw}


def facts(base=TRIAL, **kw):
    return p.facts(json.dumps(h.clean(study(base, **kw))))


def serial(day):
    return (dt.date.fromisoformat(day) - dt.date(1899, 12, 30)).days


def col(i):
    return chr(65 + i)


def workbook(studies, columns=tuple(TRIAL), stated=None, doctype="", cell=None):
    """A real .xlsx: text as shared strings, dates as Excel day counts. `cell` replaces one cell's XML."""
    strings, body = [], []

    def put(ref, v):
        if v is None:
            return ""
        if isinstance(v, int):
            return f'<c r="{ref}"><v>{v}</v></c>'
        strings.append(v)
        return f'<c r="{ref}" t="s"><v>{len(strings) - 1}</v></c>'
    table = [list(columns)] + [[serial(s[c]) if c == "FECHA_INCORPORACION" and s.get(c) else s.get(c) for c in columns]
                               for s in studies]
    for r, vals in enumerate(table, 1):
        body.append(f'<row r="{r}">' + "".join(put(f"{col(i)}{r}", v) for i, v in enumerate(vals)) + "</row>")
    ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    last = stated or len(table)
    sheet = f'<worksheet {ns}><dimension ref="A1:{col(len(columns) - 1)}{last}"/><sheetData>{"".join(body)}</sheetData></worksheet>'
    if cell:
        sheet = sheet.replace(*cell)
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("xl/workbook.xml", f'<workbook {ns} xmlns:r="{rel}"><workbookPr/><sheets><sheet name="Datos" sheetId="1" '
                                      'r:id="rId1"/><sheet name="SQL" sheetId="2" r:id="rId2"/></sheets></workbook>')
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/'
                   'relationships"><Relationship Id="rId2" Target="worksheets/sheet2.xml"/><Relationship Id="rId1" '
                   'Target="worksheets/sheet1.xml"/></Relationships>')
        z.writestr("xl/worksheets/sheet1.xml", doctype + sheet)
        z.writestr("xl/sharedStrings.xml", f"<sst {ns}>" + "".join(
            f"<si><r><t>{escape(s[:3])}</t></r><r><t>{escape(s[3:])}</t></r></si>" for s in strings) + "</sst>")
    return out.getvalue()


def harvest(studies, **kw):
    return h.to_rows(workbook(studies, **kw), "2026-08", min_rows=1, log=lambda *a: None)


# --- harvester -------------------------------------------------------------------------------------------------------
def test_one_row_per_study_of_people(monkeypatch):
    assert [r["registration_number"] for r in harvest([TRIAL, SURVEY])] == ["IS099001"]   # a title alone doesn't count yet
    monkeypatch.setattr(h, "TITLE_RULE", True)
    got = harvest([TRIAL, SURVEY, study(ID_RENIS=99002, SITUACION_REGISTRO="PENDIENTE REVISADO")])
    assert [r["registration_number"] for r in got] == ["IS099001", "IS000007"]
    assert set(got[0]) == {"registration_number", "raw_format", "raw", "registry_last_updated", "registry_version", "rights"}
    assert (got[0]["raw_format"], got[0]["registry_version"], got[0]["rights"]) == ("json", "2026-08", "cc-by")
    raw = json.loads(got[0]["raw"])
    assert raw["FECHA_INCORPORACION"] == "2024-03-05" and raw["PARTICIPANTES_ARGENTINA"] == 40
    assert raw["TITULO_COMPLETO_ENSAYO"] == TRIAL["TITULO_COMPLETO_ENSAYO"]
    assert h.SCOPE["out: PENDIENTE REVISADO"] == 1


def test_contacts_prose_and_unknown_columns_never_reach_a_row():
    s = study(TELEFONO="011 5555 0000", TITULO_COMPLETO_ENSAYO="Asma en adultos. Consultas: ada.muestra@example.org, "
              "tel. 011 5555-0000 o +54 11 5555 0000")
    got = harvest([s], columns=tuple(TRIAL) + ("TELEFONO",))[0]
    for leak in ("@", "Ada", "5555", "Texto largo", "Más texto"):
        assert leak not in got["raw"]
    assert dict(h.DROPPED_UNKNOWN) == {"TELEFONO": 1}


def test_a_protocol_number_is_not_cut_as_a_phone():
    assert h.scrub("1-0047-0002-001166-22-7") == "1-0047-0002-001166-22-7"
    assert h.scrub("2024-517284-23-00 EUCT number") == "2024-517284-23-00 EUCT number"


@pytest.mark.parametrize("change,why", [
    ({"TITULO_COMPLETO_ENSAYO": "Detección de plomo en perros y en niños"}, "out: cells or animals"),
    ({"TITULO_COMPLETO_ENSAYO": "Precios de medicamentos"}, "out: title names no people"),
    ({"TITULO_COMPLETO_ENSAYO": "Asma en niños: revisión sistemática"}, "out: review, costing or software"),
    ({"PROPOSITO_OBSERVACIONAL": "Ciencias básicas"}, "out: basic science"),
    ({"PROPOSITO_OBSERVACIONAL": "Formación RRHH"}, "out: staff training"),
    ({"TITULO_COMPLETO_ENSAYO": "Precios", "REGISTRO_SECUNDARIO": "NCT 09999998"}, "in: cites ClinicalTrials.gov"),
    ({"TITULO_COMPLETO_ENSAYO": "Parche", "TIPO_ESTUDIO": "Experimental", "FASE_INVESTIGACION_EXP": "Fase 2"}, "in: has a phase"),
    ({"TITULO_COMPLETO_ENSAYO": "MORTALIDAD POR CÁNCER"}, "out: only the title names people"),
    ({"TIPO_REGISTRO": "Disposición ANMAT", "TITULO_COMPLETO_ENSAYO": "X"}, "in: ANMAT trial"),
    ({"SITUACION_REGISTRO": "EN REVISION"}, "out: EN REVISION")])
def test_scope(change, why):
    assert h.scope(study(SURVEY, **change)) == why


def test_a_damaged_or_changed_file_stops_the_run():
    with pytest.raises(ValueError, match="sheet says it holds 9"):
        harvest([TRIAL], stated=10)
    with pytest.raises(ValueError, match="no column .*SITUACION_REGISTRO"):
        harvest([TRIAL], columns=tuple(c for c in TRIAL if c != "SITUACION_REGISTRO"))
    with pytest.raises(ValueError, match="document type"):
        harvest([TRIAL], doctype='<!DOCTYPE x [<!ENTITY a "b">]>')
    with pytest.raises(ValueError, match="kind 'e'"):
        harvest([TRIAL], cell=('<c r="A2">', '<c r="A2" t="e">'))
    with pytest.raises(ValueError, match="twice"):
        harvest([TRIAL, TRIAL])
    with pytest.raises(ValueError, match="fewer than"):
        h.to_rows(workbook([TRIAL]), log=lambda *a: None)


def page(*files, licence=h.LICENCE):
    return f"<p>{licence}</p>" + "".join(
        f'<div class="pkg-container"><a href="https://datos.salud.gob.ar/dataset/aa/resource/{i}/download/{name}">'
        f"<button>DESCARGAR</button></a><h3>Registro Nacional (RENIS) - {title}</h3></div>" for i, (title, name) in enumerate(files))


def test_the_newest_file_is_chosen_by_its_title():
    files = [("Agosto 2026", "base.xlsx"), ("Diciembre 2025", "z.xlsx"), ("Histórico hasta 2019", "h.xlsx"), ("julio 2018", "a.csv")]
    assert h.newest(page(*files)) == (2026, 8, "https://datos.salud.gob.ar/dataset/aa/resource/0/download/base.xlsx")
    with pytest.raises(RuntimeError, match="licence"):
        h.newest(page(*files, licence="Todos los derechos reservados"))
    with pytest.raises(RuntimeError, match="layout"):
        h.newest(page())
    with pytest.raises(RuntimeError, match="xlsx"):
        h.newest(page(("Marzo 2027", "base.csv")))


def test_two_requests_a_run_ten_seconds_apart(monkeypatch):
    asked, slept = [], []
    many = [study(ID_RENIS=i) for i in range(1, 4)]

    def get(url, **kw):
        asked.append(url)
        return (page(("Agosto 2026", "base.xlsx")).encode() if url == h.DATASET else workbook(many)), {}
    monkeypatch.setattr(h, "get", get)
    monkeypatch.setattr(h, "MIN_ROWS", 1)
    monkeypatch.setattr(h.to_rows, "__defaults__", (None, 1, print))
    monkeypatch.setattr(h.time, "sleep", slept.append)
    monkeypatch.setattr(h, "_LOADED", [])
    quiet = lambda *a: None  # noqa: E731
    assert h.expected(quiet) == len(list(h.harvest(quiet))) == 3
    assert len(asked) == 2 and slept == [h.PAUSE]


class Answer(io.BytesIO):
    def __init__(self, status, body=b"ok"):
        super().__init__(body)
        self.status_code, self.headers = status, {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise OSError(self.status_code)

    def iter_content(self, n):
        return iter(lambda: self.read(n), b"")


def test_requests_are_verified_retried_and_never_pushed_past_a_refusal(monkeypatch):
    import requests
    asked, answers = [], [Answer(503), Answer(200)]

    def fake(url, **kw):
        asked.append(kw)
        return answers.pop(0)
    monkeypatch.setattr(requests, "get", fake)
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    assert h.get("https://example.org/x", log=lambda *a: None)[0] == b"ok" and len(asked) == 2
    assert asked[0]["headers"] == {"User-Agent": h.UA}
    bundle = open(asked[0]["verify"]).read()   # the usual roots plus the certificate the portal forgets to send
    assert h.INTERMEDIATE.strip() in bundle and bundle.count("BEGIN CERTIFICATE") > 50
    answers[:] = [Answer(403), Answer(200)]
    with pytest.raises(PermissionError):
        h.get("https://example.org/x")
    answers[:] = [Answer(200, b"x" * 100)]
    with pytest.raises(ValueError, match="over 10 bytes"):
        h.get("https://example.org/x", limit=10)


# --- parser ----------------------------------------------------------------------------------------------------------
def test_a_trial():
    f = facts()
    assert (f["number"], f["study_type"], f["phases"], f["randomized"], f["is_masked"]) == ("IS099001", "interventional", [3], True, True)
    assert f["start"] == ["2024-03-05", True] and (f["enrollment"], f["enrollment_is_estimated"]) == (40, True)
    assert (f["status"], f["raw_status"]) == ("recruiting", "Activo incorporando pacientes")
    assert f["conditions"] == ["Asma"] and f["interventions"] == [{"name": None, "type": "drug"}]
    assert f["sponsors"] == [{"name": "Laboratorio Ejemplo S.A.", "is_lead": True}] and f["funders"] == []
    assert f["secondary"] == [{"id": "ABC-123-301", "type": "protocol"}, {"id": "NCT09999999", "type": None}]
    assert f["national"] is True and f["countries"] == ["AR"]
    assert not {"registration_date", "last_updated_date"} & set(f)   # the export has neither, and nothing stands in


def test_a_ministry_funded_survey():
    f = facts(SURVEY)
    assert f["study_type"] == "observational" and f["status"] is None   # this status word means nothing there
    assert f["raw_status"] == "Activo incorporando pacientes"
    assert f["enrollment"] is None and f["phases"] == [] and f["interventions"] == [] and f["conditions"] == []
    assert f["funders"] == [p.MINISTRY] and f["national"] is False


@pytest.mark.parametrize("words,slug", [
    ("Finalizado", "completed"), ("Activo no incorporando", "active-not-recruiting"), ("No iniciado aún", "not-yet-recruiting"),
    ("Activo incorporando pacientes", "recruiting"), ("Suspendido", None), ("Otra cosa", None), (None, None)])
def test_status(words, slug):
    f = facts(ESTADO_RECLUTAMIENTO=words)
    assert (f["status"], f["raw_status"]) == (slug, words)


def test_an_open_status_is_unknown_five_years_after_the_start():
    old = facts(ESTADO_RECLUTAMIENTO="Activo no incorporando", FECHA_INCORPORACION="2015-03-01")
    assert old["status"] is None and old["raw_status"] == "Activo no incorporando"
    assert facts(ESTADO_RECLUTAMIENTO="Finalizado", FECHA_INCORPORACION="2015-03-01")["status"] == "completed"


@pytest.mark.parametrize("title,randomized,masked", [
    ("Estudio aleatorizado, doble ciego, en adultos", True, True),
    ("Estudio no aleatorizado, abierto, en adultos", False, False),
    ("Estudio randomizado (no ciego) en adultos", True, False),
    ("Estudio aleatorizado con enmascaramiento doble en adultos", True, True),
    ("Estudio abierto con evaluador ciego en adultos", None, None),
    ("Estudio en adultos", None, None),
    ("Nerandomilast en adultos: muestreo aleatorio", None, None),
    # the earlier study's design is not this one's; a trial's own extension doesn't undo its blinding
    ("Estudio de extensión abierta de un estudio aleatorizado y doble ciego", None, False),
    ("Estudio de etiqueta abierta en pacientes que participaron en un estudio aleatorizado", None, False),
    ("Estudio aleatorizado, doble ciego, con una extensión abierta, en adultos", True, True),
    ("Estudio abierto seguido de un estudio aleatorizado y doble ciego", True, None)])
def test_design_is_read_only_where_the_title_says_it(title, randomized, masked):
    assert p.design(title) == (randomized, masked)


@pytest.mark.parametrize("here,world,extra,national", [
    (40, 900, {}, True), (40, 40, {}, False), (40, 0, {}, False), (1, 1, {}, True), (None, None, {}, True),
    (40, 40, {"REGISTRO_SECUNDARIO": "2024-599999-11-00"}, True),
    (40, 40, {"TITULO_COMPLETO_ENSAYO": "Estudio multinacional en adultos"}, True)])
def test_national_unless_the_record_shows_the_whole_study_is_argentine(here, world, extra, national):
    assert facts(PARTICIPANTES_ARGENTINA=here, PARTICIPANTES_MUNDO=world, **extra)["national"] is national


def test_fewer_participants_worldwide_than_in_argentina_is_a_typo():
    assert facts(PARTICIPANTES_ARGENTINA=400, PARTICIPANTES_MUNDO=40)["enrollment"] is None


@pytest.mark.parametrize("value,want", [
    ("NCT 09999999", [("NCT09999999", None)]),
    ("Número de EudraCT: 2017 -099999-11", [("2017-099999-11", "EudraCT")]),
    ("2017\xad099999\xad11", [("2017-099999-11", "EudraCT")]),
    ("EU CT: 2024-599999-11-00, IND: 199999", [("2024-599999-11-00", "CTIS"), ("199999", "IND")]),
    ("U1111-9999-8888(WHO)-2023-599999-34(UE)", [("U1111-9999-8888", "UTN"), ("2023-599999-34", "CTIS")]),
    ("NCT09999999 (UNO) and NCT09999998 (DOS)", [("NCT09999999", None), ("NCT09999998", None)]),
    ("NCT09999999, CR999999", [("NCT09999999", None), ("CR999999", "protocol")]),
    ("NCT09999999 (estudio madre)", [("NCT09999999 (estudio madre)", None)]),
    ("NCT999999", [("NCT999999", None)]),              # two digits short: kept as printed, never a trial
    ("MK-9999-301", [("MK-9999-301", "protocol")]), ("PF-99999999", [("PF-99999999", None)]),   # a drug's code
    ("Expte ANMAT 1-47-99999-15-0", [("Expte ANMAT 1-47-99999-15-0", None)]),
    ("IN009999", []), ("0", []), ("no aplica", []), (None, [])])
def test_printed_numbers(value, want):
    assert [(x["id"], x["type"]) for x in p.printed_numbers(value, True)] == want


@pytest.mark.parametrize("title,want", [
    ("J9Z-MC-ABCD: Estudio de fase 2 en adultos", ["J9Z-MC-ABCD"]),
    ("Protocolo 99999999ABC3001_Estudio de fase 3", ["99999999ABC3001"]),
    ("Estudio de fase 3 en adultos. Protocolo XYZ-11-222", ["XYZ-11-222"]),
    ("Estudio de extensión en adultos que participaron en el protocolo XYZ-11-222", []),
    ("J9Z-MC-ABCD nombreHER: Estudio de fase 2", ["J9Z-MC-ABCD"]), ("J9Z-MC-ABCD/EFGH: Estudio", ["J9Z-MC-ABCD/EFGH"]),
    ("Estudio global de ejemplumab en pacientes con asma. MO99999", ["MO99999"]),
    ("Estudio de fase 3 de extensión del estudio ABC. MO99999", []),
    ("299999: Estudio de fase 4", ["299999"]), ("COVID-19: estudio en adultos", []), ("KEYNOTE-999: Estudio", []),
    ("2020-2021: estudio en adultos", []), ("Estudio de MK-9999 en adultos", [])])
def test_protocol_codes_in_titles(title, want):
    assert p.title_codes(title) == want


def test_one_code_spelled_two_ways_is_listed_once():
    f = facts(TITULO_COMPLETO_ENSAYO="MK 9999-005: Estudio de fase 2 en adultos", REGISTRO_SECUNDARIO="MK- 9999-005")
    assert f["secondary"] == [{"id": "MK-9999-005", "type": "protocol"}]


def test_numbers_reach_the_matching_lane():
    s = p.slots(facts(REGISTRO_SECUNDARIO="EU CT: 2024-599999-11; NCT09999999; U1111-9999-8888"))
    assert {(x["registry"], x["number"]) for x in s["secondary_ids"] if x["registry"]} == {
        ("ctis", "2024-599999-11-00"), ("nct", "NCT09999999"), ("utn", "U1111-9999-8888")}
    side = p.side(facts())
    assert side["cites"] == {"nct": ["NCT09999999"]} and side["protocol"] == ["ABC-123-301"]


@pytest.mark.parametrize("group,category,want", [
    ("Cáncer", "Mama", ["Cáncer: Mama"]), ("COVID-19", "Servicios de Salud y COVID-19", ["COVID-19"]),
    ("Infecciones", "Otras enfermedades infecciosas", ["Infecciones"]), ("Salud pública", "Epidemiología", []),
    ("Piel", "Desarrollo y función de la piel", []), ("Otras categorías", "Otras categorías no listadas", []), (None, None, [])])
def test_conditions(group, category, want):
    assert p.condition(group, category) == want


def test_a_study_with_nothing_filled_in():
    f, rec, slots = p.parse(json.dumps({"ID_RENIS": 5, "TITULO_COMPLETO_ENSAYO": "Asma"}))
    assert f["number"] == "IS000005" and f["national"] is True and slots["secondary_ids"] == []
    assert all(rec[k] is None for k in ("status", "start_date", "enrollment", "is_masked", "registration_date"))
    assert not (rec["sponsors"] or rec["conditions"] or rec["interventions"] or rec["countries"] or rec["study_designs"])


def misfits(schema, v, path="$"):
    """Where a value breaks the contract's schema: a wrong type, a missing or unknown key, a word outside an enum."""
    kinds = schema.get("type", [])
    kinds = [kinds] if isinstance(kinds, str) else kinds
    kind = {bool: "boolean", int: "integer", float: "number", str: "string", list: "array", dict: "object"}.get(type(v), "null")
    if kinds and kind not in kinds and not (kind == "integer" and "number" in kinds):
        return [f"{path}: {kind}, not {kinds}"]
    out = [f"{path}: {v!r} not in the enum"] if "enum" in schema and v not in schema["enum"] else []
    if kind == "object":
        props = schema.get("properties", {})
        out += [f"{path}: no {k}" for k in schema.get("required", []) if k not in v]
        for k, x in v.items():
            out += misfits(props[k], x, f"{path}.{k}") if k in props else (
                [f"{path}: unknown key {k}"] if schema.get("additionalProperties") is False else [])
    if kind == "array":
        out += [e for n, x in enumerate(v) for e in misfits(schema.get("items", {}), x, f"{path}[{n}]")]
    return out


@pytest.mark.parametrize("base", [TRIAL, SURVEY])
def test_contract_shape(base):
    """The record fits the contract, but for the registration date the open-data file leaves out."""
    import render_ctgov as rc
    f = facts(base)
    rec = p.render(f, {})
    reg = rec["primary_registration"]
    assert rec["ids"] == {"openalex": "https://openalex.org/R_TBD", "renis": f["number"]}
    assert reg["id"] == f"renis:{f['number']}" and reg["license"] == "cc-by" and reg["landing_page_url"] == p.LANDING
    assert reg["registration_date"] is None and rec["registration_date"] is None
    assert reg["start_date"] == base["FECHA_INCORPORACION"] and reg["start_date_is_estimated"] is True
    assert rec["start_date"] == (None if f["national"] else base["FECHA_INCORPORACION"])
    assert rec["study_designs"][0]["id"].endswith("randomized-controlled-trial" if base is TRIAL else "observational-study")
    schema = json.load(open(os.path.join(CT, "trial_build", "contract", "schema.json")))
    assert misfits(schema, {"id": 1, "nope": 2})   # the check itself can fail
    assert [e for e in misfits(schema, rec) if "registration_date" not in e and "registration_year" not in e] == []
    assert rc.scrub_emails(rec) == rec
