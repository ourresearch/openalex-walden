"""Parse one Taiwanese drug trial (harvest_tfda.py's raw JSON: every saved version of one application) into the shared
`facts` dict (registry_trial.py) (oxjob #3265).

Which version speaks: the newest by the file's update date. The date has no time, so a trial saved twice in a day leaves
several newest rows. Where they disagree on a field, the value the previous version didn't have is the newer one; when
that doesn't settle it the field is null.

What the file says, and what it doesn't:
- Title: the column asks for the Chinese title; about one trial in ten gives only an English one. When an older version
  printed the title in English, that is the title and the current Chinese one is `scientific_title`.
- No sponsor. The file names only the applicant (臨床試驗申請者), and about a third of the applicants are contract
  research companies filing for a sponsor the file doesn't name. So `sponsors` is empty, never the applicant.
- No status, sites, investigators, drugs, study type (some entries are observational), masking or registration date:
  null or empty. Randomized or blinded appears only inside titles, which are not read for facts.
- Dates are "expected" (預計) start and end: estimated, always. Dates before 1995 are placeholders (1900/01/01). An end
  before its start leaves both null, since the file can't say which is wrong.
- Scale (本臨床試驗規模) decides what the record speaks for. A multinational trial's dates and size here are the Taiwan
  part's (`national`), and its planned worldwide number is the whole trial's. A trial the file calls Taiwan-only, at one or several centres, is the whole trial, unless its
  planned worldwide number is larger than its Taiwan number.
- Enrollment is the planned Taiwan number when it is one plain number; a range, "about 9" or 0 (an unfilled box) is null.
- Conditions are the indication column's lines when they are names. The column also holds label sentences, aims and
  criteria lists (prose) and names wrapped over two lines that can't be told from a list: those are left out.
- Secondary IDs: the sponsor's protocol code as printed, then each code inside a compound one ("C5691003/SGN35-031"),
  ethics-board and EU numbers, and the older or newer receipt of a trial filed twice. Versions and dates typed after a
  code are cut.
- No page per trial can be linked (the file carries no link or page key): every record links to the dataset's page.
"""
import collections
import json
import re
import unicodedata

import registry_trial as rt

PARSER_VERSION = "tfda-1"
SOURCE_ID = "https://openalex.org/S7407161264"
SOURCE_NAME = "Taiwan FDA Drug Clinical Trials"
LICENSE = "other-oa"    # Open Government Data License (Taiwan) 1.0, as works under other government open licences
LANDING = "https://data.gov.tw/dataset/177198"

RECEIPT, CODE, TITLE, APPLICANT = "TFDA收文號", "臨床試驗計畫書編號", "臨床試驗計畫中文名稱", "臨床試驗申請者"
PHASE, SCALE, START, END = "臨床試驗期別", "本臨床試驗規模", "試驗預計執行期間起", "試驗預計執行期間迄"
N_GLOBAL, N_TAIWAN, INDICATION, UPDATED = "全球預計受試者人數", "台灣預計受試者人數", "適應症中文", "資料更新時間"
PHASES = {"Phase Ⅰ": [1], "Phase Ⅱ": [2], "Phase Ⅲ": [3], "Phase Ⅳ": [4], "Phase Ⅰ,Phase Ⅱ": [1, 2],
          "Phase Ⅱ,Phase Ⅲ": [2, 3], "其他": [], "0": [], "": []}      # 其他 = other; 0 = the box left empty
TAIWAN_ONLY, MULTINATIONAL = {"台灣單中心", "台灣多中心"}, {"多國多中心"}
UNMAPPED = collections.Counter()    # (field, the registry's word) this parser has no rule for

CJK = re.compile(r"[\u3400-\u9fff]")
NO_VALUE = re.compile(r"(?i)\W*|無|沒有|未定|尚未決定|不適用|不會申請適應症|未列編號.*|n\.?/?a\.?|none|nil|test|x+", re.S)
# after a code: the protocol's version, amendment or date, or the review centre's own file number: no part of it
CODE_TAIL = re.compile(r"(?i)[\s,;/(，；]+(?:(?:protocol )?(?:am\w{0,6}ment|addendum|version|ver\.|(?:effective )?date|edition|CDE\s*編號)"
                       r"|v\d{1,2}(?:\.\d+)*(?![\d-])|第.{1,3}版"
                       r"|\d{1,2}[ /-](?:\d{1,2}|[a-z]{3,9})[ /-]\d{4}\b|[a-z]{3,9}\.? \d{1,2}, ?\d{4}\b).*$", re.S)
NOT_A_CODE = re.compile(r"(?i)(?:version|ver)[ .]?\d.*|v[ .]?\d{1,2}(?:\.\d+)*(?:-?20\d{6})?|\d{4}/\d{1,2}/\d{1,2}.*|[a-z]{3,9}\.? ?\d{1,2}, ?\d{4}.*", re.S)
CODE_LABEL = re.compile(r"(?i)^(?:protocol (?:number|no\.?)|計畫書?編號)\s*[:：]?\s*")
ETHICS = re.compile(r"(?i)^IRB\s*(?:案號|編號|no\.?|number)?\s*[:：]\s*(?=\S*\d)")    # an ethics board's number
EU_NUMBER = re.compile(r"\b20\d{2}-\d{6}-\d{2}(?:-\d{2})?\b")
PART_LABEL = re.compile(r"^[A-Za-z\u4e00-\u9fff ]{2,20}[:：]\s*|^formerly ")    # "ISA: J1V-MC-BT01" inside a compound code
COMPOUND = re.compile(r"(?i)^BAY ?(?:q ?)?\d")    # Bayer prints the compound's code beside the study's: not a study number
PROSE = re.compile(r"試驗|評估|研究|許可證|年齡|月齡|歲|適用於|適用在|用以|用來|作為|可使|可讓|可用於|療效|受試者|服用|注射|劑量|目的|診斷標準|條件|用於|納入|造影|偵測|作用|藥理|(?i:detection)"
                   r"|^(?:此|本|這|對於|對|該|經)|。.|\. [A-Z]|(?i:\b(?:study|trial|is|are|was|to evaluate|who|indicated)\b)")
CONDITION_CHARS = 100    # counted by width(): 40 Chinese characters
LABEL = re.compile(r"(?i)^(?:(?:宣稱)?適應症|indications?)\s*(?:[:：]\s*|$)")
PART = re.compile(r"(?i)^(?:part|arm|cohort|療法|族群|第)\s*#?\s*[A-Z0-9]{1,2}\s*(?:部分|組)?\s*[:：]\s*")    # "Part A: "
BULLET = re.compile(r"^(?:[•·●◎※*\-–−\s、]+|\(?\d{1,2}[.、)．](?!\d)\s*|\(\d{1,2}\)\s*|[一二三四五六七八九]、|[a-h]\.\s*)+")
# Unmarked lines are a list only when each is a whole disease name; otherwise one name may be wrapped over two lines.
DISEASE = re.compile(r"[症病癌瘤炎痛疹癬瘡]|感染|障礙|不全|衰竭|血壓|中風|梗塞|出血|缺乏|氣喘|糖尿|肥胖|損傷|貧血|休克|血栓|狹窄|硬化|纖維化|腫脹"
                     r"|(?i:cancers?|carcinomas?|tumou?rs?|lymphoma|leuk[a]?emia|melanoma|sarcoma|myeloma|diseases?|syndromes?"
                     r"|disorders?|diabetes|mellitus|infections?|\w+itis|\w+osis|asthma|copd|failure|deficiency|\w*hypertension"
                     r"|an[a]?emia|dementia|stroke|infarction|\w+emia|\w+uria|pneumonia|\w+ectasis|\w+plasia|viruses)\b")
FRAGMENT = re.compile(r"^(?:[a-z(（\[]|及|和|或|與|併|症狀)|(?:[、，,]|及|和|或|之|的|實體"
                      r"|(?i:\b(?:and|or|of|in|with|to|the|by|primary|advanced|metastatic|associated)))$")


def newest(versions, key, same=lambda a: a):
    """The current value of one column, or None when the newest rows disagree and the version before can't settle it."""
    last = max(v[UPDATED] for v in versions)
    now = {same(v[key]): v[key] for v in versions if v[UPDATED] == last}
    if len(now) > 1:
        older = [v for v in versions if v[UPDATED] < last]
        before = max((v[UPDATED] for v in older), default=None)
        had = {same(v[key]) for v in older if v[UPDATED] == before}
        now = {k: x for k, x in now.items() if k not in had}
    return next(iter(now.values())) if len(now) == 1 else None


def one_line(s):
    return re.sub(r"\s+", " ", s or "").strip()


def titles(versions):
    """(title, scientific title): see the module docstring. An undecided tie takes the longest wording."""
    dated = sorted({(v[UPDATED], one_line(v[TITLE])) for v in versions if v[TITLE]}, key=lambda x: (x[0], len(x[1]), x[1]))
    if not dated:
        return None, None
    current = newest([v for v in versions if v[UPDATED] <= dated[-1][0]], TITLE)
    current = one_line(current) or dated[-1][1]
    english = [t for _, t in dated if not CJK.search(t) and len(t) >= 20]
    if CJK.search(current) and english:
        return english[-1], current
    return current, None


def day(s):
    s = (s or "").replace("/", "-")
    return s if rt.date_parts(s) == (s, "day") and s >= "1995" else None


def count(s):
    """A plain positive number, or None ("40-60", "約9", "0")."""
    s = unicodedata.normalize("NFKC", s or "").strip()
    return (int(s.replace(",", "")) or None) if re.fullmatch(r"\d+|\d{1,3}(?:,\d{3})+", s) else None


# "XY1001/ABC-101", "XY-0683, Protocol 103": the first part is the study drug. Every trial of that drug would share it, so
# such a code is kept whole.
DRUG_FIRST = re.compile(r"(?i)[a-z]{1,4}-?\d{2,4}\s*(?:/|,\s*protocol\b)|.*/\s*[a-z]{1,3}\d{2,3}$")


def codes(printed):
    """[{id, type}] from the protocol-code column: the code as printed, then the codes inside it."""
    s = CODE_LABEL.sub("", one_line(printed))
    if NO_VALUE.fullmatch(s) or NOT_A_CODE.fullmatch(s) or len(CJK.findall(s)) > 8:    # a title typed into the box
        return []
    if ETHICS.match(s):
        return [{"id": ETHICS.sub("", s), "type": "IRB"}]
    eu = EU_NUMBER.findall(s)
    if eu:
        s = re.sub(r"(?i)\(?\s*(?:eudra ?ct|eu ?ct|ctis)?\s*(?:number|no\.?)?\s*[:：]?\s*" + EU_NUMBER.pattern + r"\s*\)?", "", s)
    s = CODE_TAIL.sub("", s).strip(" ,;/(，；")
    if not re.search(r"\d", s) and (re.search(r"\s", s) or CJK.search(s) or len(re.findall(r"[A-Z]", s)) < 2):
        s = ""                                     # words typed into the box ("Study Protocol"), not a code ("ABCTRIAL")
    out = [{"id": s, "type": "protocol"}] if s else []
    parts = [PART_LABEL.sub("", p.strip()) for p in re.split(r"[/,;()\[\]，；、（）]", s)]
    parts = [p for p in parts if p]
    if len(parts) > 1 and all(len(p) >= 5 for p in parts) and not DRUG_FIRST.match(s):
        out += [{"id": p, "type": "protocol"} for p in parts if re.search(r"\d", p) and not COMPOUND.match(p)]
    return out + [{"id": n, "type": "EudraCT"} for n in eu]


def width(s):
    """Length as English letters: a Chinese character says about what 2.5 letters do."""
    return sum(2.5 if CJK.match(c) else 1 for c in s)


# A line that names a drug or a vaccine, not what it is for.
PRODUCT = re.compile(r"(?i)(?:劑|藥物|用藥|疫苗|避孕藥)\W*$|agonist|antidote|contraceptive|for systemic use$")


def conditions(printed):
    """The indication column as names, or [] when it is prose (a sentence, an aim, a list of criteria) or can't be told
    apart into names."""
    lines = [x for x in (one_line(x) for x in (printed or "").split("\n")) if x]
    labelled = [x for x in lines if LABEL.match(x)]
    lines = [x for x in (LABEL.sub("", x) for x in (labelled if any(LABEL.sub("", x) for x in labelled) else lines)) if x]
    marked = all(BULLET.match(x) for x in lines) or all(x.endswith((";", "；", "。")) for x in lines[:-1])
    if len(lines) > 12 or not marked and any(FRAGMENT.search(x) or not DISEASE.search(x) for x in lines):
        return []
    out = []
    for x in lines:
        x = PART.sub("", BULLET.sub("", x)).strip(" 。;；,，、*")
        if x.endswith((":", "：")) or PROSE.search(x) or PRODUCT.search(x) or width(x) > CONDITION_CHARS:
            return []                              # one sentence among the lines: the others belong to it
        if x and not NO_VALUE.fullmatch(x):
            out.append(x)
    return list(dict.fromkeys(out))


def word(field, value, known):
    if value is not None and value not in known:
        UNMAPPED[(field, value)] += 1
    return value


def facts(raw):
    doc = json.loads(raw) if isinstance(raw, str) else raw
    number, versions = doc[RECEIPT], doc["versions"]
    now = {k: newest(versions, k) for k in (CODE, PHASE, SCALE, START, END, N_GLOBAL, N_TAIWAN, INDICATION)}
    title, scientific = titles(versions)
    start, end = day(now[START]), day(now[END])
    if start and end and end < start:
        start = end = None
    n_tw, n_all = count(now[N_TAIWAN]), count(now[N_GLOBAL])
    scale = word("scale", now[SCALE], TAIWAN_ONLY | MULTINATIONAL | {"0", ""})
    # codes of a same-day tie are all real names of the trial: keep each
    last = max(v[UPDATED] for v in versions)
    printed = [now[CODE]] if now[CODE] is not None else sorted({v[CODE] for v in versions if v[UPDATED] == last})
    secondary = [c for p in printed for c in codes(p)]
    secondary += [{"id": n, "type": RECEIPT} for n in sorted({v[RECEIPT] for v in versions} - {number, ""})]
    return {
        "registry": "tfda", "number": number, "landing_page_url": LANDING,
        "source_id": SOURCE_ID, "source_name": SOURCE_NAME, "license": LICENSE,
        "title": title, "scientific_title": scientific, "secondary": secondary,
        "study_type": None,
        "phases": PHASES.get(word("phase", now[PHASE], PHASES), []),
        "status": None, "raw_status": None,
        "registration_date": None, "last_updated_date": last.replace("/", "-") or None,
        "start": [start, True if start else None], "completion": [end, True if end else None],
        "enrollment": n_tw, "enrollment_is_estimated": True if n_tw else None,
        "enrollment_trial_wide": n_all, "applicant": newest(versions, APPLICANT),
        "national": not (scale in TAIWAN_ONLY and not (n_all and n_tw and n_all > n_tw)),
        "countries": ["TW"],
        "conditions": conditions(now[INDICATION]),
        "has_results": False,
    }


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
