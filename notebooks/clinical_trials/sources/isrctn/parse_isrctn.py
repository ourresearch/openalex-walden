"""Parse one ISRCTN record (the bronze `raw` XML) into the clinical-trials contract shape (oxjob #3265).

render(raw, m) -> dict | None: the trial record built from this one registration, as the ClinicalTrials.gov parser
builds it from one study (id R_TBD, links empty; the build mints, matches, groups and links). `m` is the build's
match rows, the same shape the ClinicalTrials.gov renderer takes (sponsors / sites / investigators by printed name,
ids, extra_registrations, works lists, awards, funders, ...), so `ctgov_parse.matches` builds it for both.
parse(raw) -> (study, record, slots): the silver build's interface, as `ctgov_parse.parse`: study is the record's
XML after the fetch's allowlist (isrctn_harvest.clean) runs again, so nothing outside it reaches silver.
slots(study) -> dict: silver's typed facts for the matching and link lanes, in `silver.SLOTS_SCHEMA`'s shape.
extras(raw) -> dict: further facts other lanes use (secondary numbers, typed publication links, grant codes,
funder names, sponsor ROR IDs, contacts' ORCIDs).

Stdlib only, so it runs in a Spark UDF; the silver build bundles this file with isrctn_harvest.py.

What ISRCTN gives and what it doesn't, and the rules applied (clinical-trials schema, oxjob #3244):
- Facts only. ISRCTN's terms (https://www.isrctn.com/page/terms) put the plain English summary, study objectives,
  intervention text, outcome measures, results, publication plan and IPD statement under CC BY: none of them is read
  here, so outcomes and arms stay empty. Intervention types and drug/device names are separate fields, metadata by
  the same terms, so `interventions` carries them (#3255, 10 Dec 2026; CARRY_INTERVENTIONS turns them off).
- Status: ISRCTN stores none; it shows one computed from the recruitment and end dates unless an editor set one
  (Stopped, Suspended, Enrolling by invitation). `status` follows what ISRCTN shows on the day the record is parsed
  (the nightly re-parse moves it), with ISRCTN's words in `raw_status`. Stopped becomes terminated when a final
  enrolment above zero is reported, else null: ISRCTN prints 0 until a final count is given, so 0 is not "none".
- Dates are day precision; ISRCTN doesn't say whether they are planned or actual, so `*_is_estimated` is null,
  except a start marked "Anticipated". Enrollment: the final count when given (not estimated), else the target.
- Sponsors are listed as equals: the first is the lead sponsor, the rest collaborators.
- Funders: names only. Funders are matched by name or ROR (#2373); the fetch's allowlist drops ISRCTN's registry id
  for a funder, here and at the fetch.
- Investigators: contacts typed principal investigator or scientific contact whose details ISRCTN shows publicly;
  public-only contacts (trial administrators) are left out. Their ORCID goes to `raw_orcid`, never `author.orcid`.
"""
import datetime as dt
import math
import re
import urllib.parse
import xml.etree.ElementTree as ET

N = "{http://www.67bricks.com/isrctn}"
PARSER_VERSION = "isrctn-3"   # bump when a change moves any parsed value
CARRY_INTERVENTIONS = True

PHASES = {"Phase 0": ["early-phase-1"], "Phase I": ["phase-1"], "Phase II": ["phase-2"], "Phase III": ["phase-3"],
          "Phase IV": ["phase-4"], "Phase I/II": ["phase-1", "phase-2"], "Phase II/III": ["phase-2", "phase-3"],
          "Phase III/IV": ["phase-3", "phase-4"]}
PHASE_NAME = {"early-phase-1": "Early Phase 1", "phase-1": "Phase 1", "phase-2": "Phase 2", "phase-3": "Phase 3",
              "phase-4": "Phase 4"}
STATUS_NAME = {"not-yet-recruiting": "Not yet recruiting", "recruiting": "Recruiting",
               "enrolling-by-invitation": "Enrolling by invitation", "active-not-recruiting": "Active, not recruiting",
               "suspended": "Suspended", "terminated": "Terminated", "completed": "Completed", "withdrawn": "Withdrawn"}
ITYPE = {"Drug": "drug", "Device": "device", "Biological/Vaccine": "biological", "Procedure/Surgery": "procedure",
         "Behavioural": "behavioral", "Supplement": "dietary-supplement", "Genetic": "genetic",
         "Radiotherapy": "radiation", "Drug/Device": "combination-product", "Other": "other"}   # Mixed: no type
SPONSOR_TYPE = {"Industry": "company", "Government": "government", "University/education": "education",
                "Hospital/treatment centre": "healthcare", "Charity": "nonprofit"}
ROLE = {"Principal investigator": "principal-investigator", "Scientific": "scientific-contact"}
ROLE_NAME = {"principal-investigator": "Principal investigator", "scientific-contact": "Scientific contact"}
# ISRCTN's age range when no limits are given -> accepts (children, adults 18-64, older adults 65+). "Adult" may or
# may not take people over 65, and "Senior" says nothing of younger adults: those stay unknown.
AGE_RANGE = {"All": [True, True, True], "Neonate": [True, False, False], "Child": [True, False, False],
             "Adult": [False, True, None], "Senior": [False, None, True]}
AGE_DIV = {"years": 1, "months": 12, "weeks": 52.1775, "days": 365.25, "hours": 8766}

# ISRCTN's recruitment-country list (its API documentation, v0.5) plus the UK nations it uses for trial centres.
COUNTRY = {
    'Afghanistan': 'AF', 'Aland Islands': 'AX', 'Albania': 'AL', 'Algeria': 'DZ', 'American Samoa': 'AS',
    'Andorra': 'AD', 'Angola': 'AO', 'Anguilla': 'AI', 'Antarctica': 'AQ', 'Antigua and Barbuda': 'AG',
    'Argentina': 'AR', 'Armenia': 'AM', 'Aruba': 'AW', 'Australia': 'AU', 'Austria': 'AT', 'Azerbaijan': 'AZ',
    'Bahamas': 'BS', 'Bahrain': 'BH', 'Bangladesh': 'BD', 'Barbados': 'BB', 'Belarus': 'BY', 'Belgium': 'BE',
    'Belize': 'BZ', 'Benin': 'BJ', 'Bermuda': 'BM', 'Bhutan': 'BT', 'Bolivia': 'BO',
    'Bonaire Saint Eustatius and Saba': 'BQ', 'Bosnia and Herzegovina': 'BA', 'Botswana': 'BW',
    'Bouvet Island': 'BV', 'Brazil': 'BR', 'British Indian Ocean Territory': 'IO', 'Brunei': 'BN', 'Bulgaria': 'BG',
    'Burkina Faso': 'BF', 'Burundi': 'BI', 'Cambodia': 'KH', 'Cameroon': 'CM', 'Canada': 'CA', 'Cape Verde': 'CV',
    'Cayman Islands': 'KY', 'Central African Republic': 'CF', 'Chad': 'TD', 'Chile': 'CL', 'China': 'CN',
    'Christmas Island': 'CX', 'Cocos (Keeling) Islands': 'CC', 'Colombia': 'CO', 'Comoros': 'KM', 'Congo': 'CG',
    'Congo, Democratic Republic': 'CD', 'Cook Islands': 'CK', 'Costa Rica': 'CR', "Cote d'Ivoire": 'CI',
    'Croatia': 'HR', 'Cuba': 'CU', 'Curacao': 'CW', 'Cyprus': 'CY', 'Czech Republic': 'CZ', 'Denmark': 'DK',
    'Djibouti': 'DJ', 'Dominica': 'DM', 'Dominican Republic': 'DO', 'Ecuador': 'EC', 'Egypt': 'EG',
    'El Salvador': 'SV', 'England': 'GB', 'Equatorial Guinea': 'GQ', 'Eritrea': 'ER', 'Estonia': 'EE',
    'Ethiopia': 'ET', 'Falkland Islands': 'FK', 'Faroe Islands': 'FO', 'Fiji': 'FJ', 'Finland': 'FI', 'France': 'FR',
    'French Guiana': 'GF', 'French Polynesia': 'PF', 'French Southern Territories': 'TF', 'Gabon': 'GA',
    'Gambia': 'GM', 'Georgia': 'GE', 'Germany': 'DE', 'Ghana': 'GH', 'Gibraltar': 'GI', 'Greece': 'GR',
    'Greenland': 'GL', 'Grenada': 'GD', 'Guadeloupe': 'GP', 'Guam': 'GU', 'Guatemala': 'GT', 'Guernsey': 'GG',
    'Guinea': 'GN', 'Guinea-Bissau': 'GW', 'Guyana': 'GY', 'Haiti': 'HT', 'Heard Island and Mcdonald Islands': 'HM',
    'Holy See (Vatican City State)': 'VA', 'Honduras': 'HN', 'Hong Kong': 'HK', 'Hungary': 'HU', 'Iceland': 'IS',
    'India': 'IN', 'Indonesia': 'ID', 'Iran': 'IR', 'Iraq': 'IQ', 'Ireland': 'IE', 'Isle of Man': 'IM',
    'Israel': 'IL', 'Italy': 'IT', 'Jamaica': 'JM', 'Japan': 'JP', 'Jersey': 'JE', 'Jordan': 'JO',
    'Kazakhstan': 'KZ', 'Kenya': 'KE', 'Kiribati': 'KI', 'Korea, North': 'KP', 'Korea, South': 'KR', 'Kosovo': 'XK',
    'Kuwait': 'KW', 'Kyrgyzstan': 'KG', 'Laos': 'LA', 'Latvia': 'LV', 'Lebanon': 'LB', 'Lesotho': 'LS',
    'Liberia': 'LR', 'Libya': 'LY', 'Liechtenstein': 'LI', 'Lithuania': 'LT', 'Luxembourg': 'LU', 'Macao': 'MO',
    'Macedonia': 'MK', 'Madagascar': 'MG', 'Malawi': 'MW', 'Malaysia': 'MY', 'Maldives': 'MV', 'Mali': 'ML',
    'Malta': 'MT', 'Marshall Islands': 'MH', 'Martinique': 'MQ', 'Mauritania': 'MR', 'Mauritius': 'MU',
    'Mayotte': 'YT', 'Mexico': 'MX', 'Micronesia, Federated States of': 'FM', 'Moldova': 'MD', 'Monaco': 'MC',
    'Mongolia': 'MN', 'Montenegro': 'ME', 'Montserrat': 'MS', 'Morocco': 'MA', 'Mozambique': 'MZ', 'Myanmar': 'MM',
    'Namibia': 'NA', 'Nauru': 'NR', 'Nepal': 'NP', 'Netherlands': 'NL', 'Netherlands Antilles': 'AN',
    'New Caledonia': 'NC', 'New Zealand': 'NZ', 'Nicaragua': 'NI', 'Niger': 'NE', 'Nigeria': 'NG', 'Niue': 'NU',
    'Norfolk Island': 'NF', 'Northern Ireland': 'GB', 'Northern Mariana Islands': 'MP', 'Norway': 'NO', 'Oman': 'OM',
    'Pakistan': 'PK', 'Palau': 'PW', 'Palestinian Territory': 'PS', 'Panama': 'PA', 'Papua New Guinea': 'PG',
    'Paraguay': 'PY', 'Peru': 'PE', 'Philippines': 'PH', 'Pitcairn': 'PN', 'Poland': 'PL', 'Portugal': 'PT',
    'Puerto Rico': 'PR', 'Qatar': 'QA', 'Reunion': 'RE', 'Romania': 'RO', 'Russian Federation': 'RU', 'Rwanda': 'RW',
    'Saint Barthelemy': 'BL', 'Saint Helena': 'SH', 'Saint Kitts and Nevis': 'KN', 'Saint Lucia': 'LC',
    'Saint Martin (French part)': 'MF', 'Saint Pierre and Miquelon': 'PM', 'Saint Vincent and the Grenadines': 'VC',
    'Samoa': 'WS', 'San Marino': 'SM', 'Sao Tome and Principe': 'ST', 'Saudi Arabia': 'SA', 'Scotland': 'GB',
    'Senegal': 'SN', 'Serbia': 'RS', 'Seychelles': 'SC', 'Sierra Leone': 'SL', 'Singapore': 'SG',
    'Sint Maarten (Dutch part)': 'SX', 'Slovakia': 'SK', 'Slovenia': 'SI', 'Solomon Islands': 'SB', 'Somalia': 'SO',
    'South Africa': 'ZA', 'South Georgia and the South Sandwich Is': 'GS', 'South Sudan': 'SS', 'Spain': 'ES',
    'Sri Lanka': 'LK', 'Sudan': 'SD', 'Suriname': 'SR', 'Svalbard and Jan Mayen': 'SJ', 'Swaziland': 'SZ',
    'Sweden': 'SE', 'Switzerland': 'CH', 'Syria': 'SY', 'Taiwan': 'TW', 'Tajikistan': 'TJ', 'Tanzania': 'TZ',
    'Thailand': 'TH', 'Timor-Leste': 'TL', 'Togo': 'TG', 'Tokelau': 'TK', 'Tonga': 'TO', 'Trinidad and Tobago': 'TT',
    'Tunisia': 'TN', 'Turkey': 'TR', 'Turkmenistan': 'TM', 'Turks and Caicos Islands': 'TC', 'Tuvalu': 'TV',
    'Uganda': 'UG', 'Ukraine': 'UA', 'United Arab Emirates': 'AE', 'United Kingdom': 'GB',
    'United States Minor Outlying Islands': 'UM', 'United States of America': 'US', 'Uruguay': 'UY',
    'Uzbekistan': 'UZ', 'Vanuatu': 'VU', 'Venezuela': 'VE', 'Viet Nam': 'VN', 'Virgin Islands, British': 'VG',
    'Virgin Islands, U.S.': 'VI', 'Wales': 'GB', 'Wallis and Futuna': 'WF', 'Western Sahara': 'EH', 'Yemen': 'YE',
    'Zambia': 'ZM', 'Zimbabwe': 'ZW',
}

# Spellings trial centres use beyond the list above.
COUNTRY.update({"Türkiye": "TR", "Czechia": "CZ", "North Macedonia": "MK", "Eswatini": "SZ", "Cabo Verde": "CV",
                "United States": "US", "USA": "US", "UK": "GB", "Korea, Republic of": "KR", "South Korea": "KR",
                "Russia": "RU", "Vietnam": "VN", "Iran, Islamic Republic of": "IR", "Tanzania, United Republic of": "TZ",
                "Bolivia, Plurinational State of": "BO", "Venezuela, Bolivarian Republic of": "VE",
                "Moldova, Republic of": "MD", "Hong Kong SAR": "HK", "Palestine": "PS", "State of Palestine": "PS",
                # ISO 3166 names ISRCTN uses on newer records (full harvest, 10 Dec 2026)
                "Côte d'Ivoire": "CI", "Lao People's Democratic Republic": "LA", "Palestine, State of": "PS",
                "Brunei Darussalam": "BN", "Saint Helena, Ascension and Tristan da Cunha": "SH", "Åland Islands": "AX",
                "Réunion": "RE", "Curaçao": "CW", "Heard Island and McDonald Islands": "HM", "Saint Barthélemy": "BL",
                "South Georgia and the South Sandwich Islands": "GS"})

# Other registries' numbers, by pattern (ISRCTN's number types are free text: "nct", "ctis", "Protocol number"...).
# The same keys and patterns as the ClinicalTrials.gov parser, so a number reads the same from either side.
REGISTRY_ID = [
    ("nct", re.compile(r"^(NCT\d{8})$", re.I)),
    ("ctis", re.compile(r"^(?:CTIS)?(\d{4}-5\d{5}-\d{2}(?:-\d{2})?)$", re.I)),
    ("ctis_transitioned", re.compile(r"^(?:CTIS)?(\d{4}-\d{6}-\d{2}-\d{2})$", re.I)),
    ("eudract", re.compile(r"^(?:EudraCT[ :#-]*(?:No\.?|Number)?[ :]*)?(\d{4}-\d{6}-\d{2})$", re.I)),
    ("isrctn", re.compile(r"^(ISRCTN\d{8})$", re.I)),
    ("chictr", re.compile(r"^(ChiCTR[-\w]+)$", re.I)),
    ("anzctr", re.compile(r"^(ACTRN\d{14})$", re.I)),
    ("drks", re.compile(r"^(DRKS\d{8})$", re.I)),
    ("ctri", re.compile(r"^(CTRI/\d{4}/\d+/\d+)$", re.I)),
    ("jrct", re.compile(r"^(jRCT\w+)$")),
    ("umin", re.compile(r"^(UMIN\d{9})$", re.I)),
    ("irct", re.compile(r"^(IRCT\w+)$")),
    ("ntr", re.compile(r"^(NTR\d+|NL\d{4,5})$")),
    ("omon", re.compile(r"^(NL-OMON\d+)$", re.I)),
    ("slctr", re.compile(r"^(SLCTR/\d{4}/\d+)$", re.I)),
    ("repec", re.compile(r"^(PER-\d{3}-\d{2})$", re.I)),
    ("lbctr", re.compile(r"^(LBCTR\d+)$", re.I)),
    ("itmctr", re.compile(r"^(ITMCTR\d+)$", re.I)),
    ("rpcec", re.compile(r"^(RPCEC\d+)$", re.I)),
    ("japic", re.compile(r"^(JapicCTI-\d+)$", re.I)),
    ("jma", re.compile(r"^(JMA-II[AB]\d+)$", re.I)),
    ("chinadrugtrials", re.compile(r"^(CTR\d{8})$")),
    ("pactr", re.compile(r"^(PACTR\d+)$", re.I)),
    ("rebec", re.compile(r"^(RBR-\w+)$")),
    ("cris", re.compile(r"^(KCT\d{7})$")),
    ("tctr", re.compile(r"^(TCTR\d+)$")),
    ("utn", re.compile(r"^(U\d{4}-\d{4}-\d{4})$")),
]
UPPER = ("nct", "isrctn", "anzctr", "drks", "umin")
GRANT_TYPE = re.compile(r"grant|award|funding|funder", re.I)

# secondary_ids (SCHEMA § 3.1). ISRCTN's own number-type codes -> (type, who issues the number); any other number type
# is the registrant's free text: a grant when it says so, then another registry's number when it is one, then the
# sponsor's protocol number when it says protocol or sponsor, else other. ISRCTN names no issuer for free-text types.
NUMBER_TYPE = {"nct": ("registry", "ClinicalTrials.gov"), "eudract": ("registry", "EudraCT"), "ctis": ("registry", "CTIS"),
               "euctr": ("registry", "EU CTR"), "anzctr": ("registry", "ANZCTR"), "chictr": ("registry", "ChiCTR"),
               "ctri": ("registry", "CTRI"), "drks": ("registry", "DRKS"), "pactr": ("registry", "PACTR"),
               "iras": ("other", "IRAS"), "cpms": ("other", "CPMS"), "nihr": ("grant", "NIHR")}
PROTOCOL_TYPE = re.compile(r"protocol|sponsor", re.I)

# design_details (SCHEMA § 3.2): ClinicalTrials.gov's words, filled only where ISRCTN states the same thing. ISRCTN's
# structured design fields (interventionalTrialDesign) exist only on records from its 2025 form; older records state a
# secondary study design and trial types. "Blinded (masking used)" doesn't say how many are blinded: no value.
NON_RANDOMIZED = re.compile(r"\b(?:non|quasi|pseudo)[-\s]?randomi|\bnot\s+randomi")
INTERVENTION_MODEL = {"parallel": "parallel", "crossover": "crossover", "single": "single-group",
                      "factorial": "factorial", "sequential": "sequential",
                      "randomised parallel trial": "parallel", "randomised cross over trial": "crossover"}
MASKING = {"open (masking not used)": "open-label"}   # ClinicalTrials.gov NONE: the API reads "none" as null
PURPOSE = {"treatment": "treatment", "prevention": "prevention", "diagnostic": "diagnostic", "screening": "screening",
           "supportive care": "supportive-care", "health services research": "health-services-research",
           "basic science": "basic-science", "device feasibility": "device-feasibility"}
OBSERVATIONAL_MODEL = {"cohort study": "cohort", "case-control study": "case-control", "case series": "case-only"}
TIME_PERSPECTIVE = {"cross sectional study": "cross-sectional", "cross-section survey": "cross-sectional"}

REG_KEYS = ["id", "source", "registration_number", "landing_page_url", "doi", "display_name", "status", "raw_status",
            "registration_date", "first_posted_date", "start_date", "start_date_precision", "start_date_is_estimated",
            "primary_completion_date", "primary_completion_date_precision", "primary_completion_date_is_estimated",
            "completion_date", "completion_date_precision", "completion_date_is_estimated", "enrollment",
            "enrollment_is_estimated", "results_posted_date", "last_updated_date"]


def registry_source(sid, name):
    """A registry as the dehydrated source a work's location carries (same keys as works)."""
    return {"id": sid, "display_name": name, "issn_l": None, "issn": None, "is_oa": True, "is_in_doaj": False,
            "is_core": False, "is_suspected_hijacked": False, "listed_in": [], "host_organization": None,
            "host_organization_name": None, "host_organization_lineage": [], "host_organization_lineage_names": [],
            "type": "repository"}


ISRCTN_SOURCE = registry_source("https://openalex.org/S4363604101", "ISRCTN")   # already a repository source


def vocab(kind, slug, name):
    return {"id": f"https://openalex.org/{kind}/{slug}", "display_name": name}


def txt(el, path):
    """Stripped text at path ('a/b' in ISRCTN's namespace), or None when missing or blank."""
    if el is None:
        return None
    x = el.find("/".join(N + p for p in path.split("/")))
    v = (x.text or "").strip() if x is not None else ""
    return None if v in ("", "-") else v   # ISRCTN writes "-" for an empty field


def all_of(el, path):
    return el.findall("/".join(N + p for p in path.split("/"))) if el is not None else []


def day(ts):
    """'2020-03-19T00:00:00.000Z' -> '2020-03-19'."""
    return ts[:10] if ts and re.match(r"\d{4}-\d{2}-\d{2}", ts) else None


def years(value, unit):
    unit = (unit or "").strip().lower()
    unit = unit if unit in AGE_DIV else unit + "s"
    if value is None or unit not in AGE_DIV:
        return None
    try:
        v = float(value) / AGE_DIV[unit]
    except ValueError:
        return None
    if not math.isfinite(v) or v < 0:
        return None
    return int(v) if v == int(v) else round(v, 4)


def number(s):
    return int(s) if s and s.isdigit() else None


def person_name(*parts):
    return " ".join(p.strip() for p in parts if p and p.strip()) or None


def orcid(s):
    m = re.search(r"(\d{4}-\d{4}-\d{4}-\d{3}[\dX])", s or "", re.I)
    return f"https://orcid.org/{m.group(1).upper()}" if m else None


def unmatched_institution(name, typ=None, country=None):
    return {"id": None, "display_name": name, "ror": None, "country_code": country, "type": typ, "lineage": []}


def clean_title(t):
    """A trial's shown title: trimmed, one closing full stop dropped (a title isn't a sentence); an ellipsis stays.
    The registration keeps ISRCTN's own text."""
    if not t:
        return t
    t = t.strip()
    return t[:-1].rstrip() if t.endswith(".") and not t.endswith("..") else t


def registry_ids(candidates, every=False):
    """{registry key: number} from (value, number type) pairs: the first number of each registry wins.
    every=True: {registry key: [every distinct number, in order]}, for grouping (a second number is a conflict)."""
    out = {}
    for value, ntype in candidates:
        if GRANT_TYPE.search(ntype or ""):
            continue   # a grant code shaped like a registry number isn't one
        raw = (value or "").strip().replace(" ", "")
        if (ntype or "").lower() == "ctis" and raw.upper().startswith("CTIS"):
            raw = raw[4:].lstrip(":#-")
        for key, rx in REGISTRY_ID:
            m = rx.match(raw)
            if not m:
                continue
            k = "ctis" if key == "ctis_transitioned" else key
            v = m.group(1).upper() if k in UPPER else m.group(1)
            if key == "eudract" and (ntype or "").lower() == "ctis":
                k = "ctis"
            if k == "ctis" and v.count("-") == 2:
                v += "-00"  # the full EU CT number, as CTIS and papers print it
            if every:
                out.setdefault(k, [])
                if v not in out[k]:
                    out[k].append(v)
            else:
                out.setdefault(k, v)
            break
    return out


def status(override, recruit_start, recruit_end, end, final, today):
    """(status slug, ISRCTN's words) as ISRCTN shows them on `today` (dates as 'YYYY-MM-DD' strings)."""
    key = (override or "").strip().lower()
    if key == "stopped":
        return ("terminated" if final else None), override
    d = today.isoformat()
    if key == "suspended":
        return "suspended", override
    if end and d > end:
        return "completed", "Completed"
    if key == "enrolling by invitation":
        return "enrolling-by-invitation", override
    if recruit_start and d < recruit_start:
        return "not-yet-recruiting", "Not yet recruiting"
    if recruit_end and d > recruit_end:
        return "active-not-recruiting", "No longer recruiting"
    if recruit_start:
        return "recruiting", "Recruiting"
    return None, None


def _parse(raw):
    root = ET.fromstring(raw)
    if root.tag != N + "fullTrial":
        raise ValueError(f"not an ISRCTN fullTrial record: {root.tag}")
    t = root.find(N + "trial")
    num = "ISRCTN" + (t.findtext(N + "isrctn") or "").strip()
    parties = {}
    for kind in ("contact", "sponsor", "funder"):
        parties[kind] = {e.get("id"): e for e in root.findall(N + kind)}
    order = lambda kind, tag: [parties[kind][i.text] for i in all_of(t, "parties/" + tag)  # noqa: E731
                               if i.text in parties[kind]]
    return root, t, num, order("contact", "contactId"), order("sponsor", "sponsorId"), order("funder", "funderId")


def _secondary(t):
    """(value, number type) pairs: the fixed external-reference fields first, then the typed secondary numbers."""
    pairs = [(txt(t, "externalRefs/clinicalTrialsGovNumber"), "nct"), (txt(t, "externalRefs/eudraCTNumber"), "eudract")]
    for s in all_of(t, "externalRefs/secondaryNumbers/secondaryNumber"):
        pairs.append((s.get("canonicalSecondaryNumber") or (s.text or "").strip(), s.get("numberType")))
    return [(v, ty) for v, ty in pairs if v]


def secondary_ids(t, num):
    """Every number ISRCTN lists besides its own, as printed, typed (SCHEMA § 3.1): the sponsor's protocol numbers
    first, then the rest in ISRCTN's order (its typed secondary numbers, then the fixed ClinicalTrials.gov, EudraCT and
    IRAS fields when they add a number). A value with no digit is a placeholder ("Nil known", "TBC", "Grant Code:")."""
    printed = [((s.text or "").strip() or s.get("canonicalSecondaryNumber"), s.get("numberType"))
               for s in all_of(t, "externalRefs/secondaryNumbers/secondaryNumber")]
    printed += [(txt(t, "externalRefs/" + f), ty) for f, ty in
                (("clinicalTrialsGovNumber", "nct"), ("eudraCTNumber", "eudract"), ("irasNumber", "iras"))]
    out, seen = [], {num.upper()}
    for value, ntype in printed:
        value = (value or "").strip()
        if not re.search(r"\d", value) or value.upper() in seen:
            continue
        seen.add(value.upper())
        ntype = (ntype or "").strip()
        if ntype.lower() in NUMBER_TYPE:
            typ, domain = NUMBER_TYPE[ntype.lower()]
        elif GRANT_TYPE.search(ntype) or GRANT_TYPE.match(value):   # "Grant Codes: 848002" typed protocol number
            typ, domain = "grant", None
        elif registry_ids([(value, ntype)]):
            typ, domain = "registry", None
        else:
            typ, domain = ("sponsor-protocol" if PROTOCOL_TYPE.search(ntype) else "other"), None
        out.append({"id": value, "type": typ, "domain": domain})
    return [x for x in out if x["type"] == "sponsor-protocol"] + [x for x in out if x["type"] != "sponsor-protocol"]


def design_details(t, primary_design, randomized):
    """ISRCTN's design in ClinicalTrials.gov's words where it states one (SCHEMA § 3.2); null when it states none.
    `randomized`: the render's reading of allocation, so design_details and study_designs agree."""
    design = t.find(N + "trialDesign")
    secondary = (txt(design, "secondaryStudyDesign") or "").lower()
    allocation = (txt(design, "interventionalTrialDesign/allocation") or "").lower()
    out = dict.fromkeys(["allocation", "intervention_model", "primary_purpose", "masking", "observational_model",
                         "time_perspective"])
    if primary_design == "Interventional":
        if randomized:
            out["allocation"] = "randomized"
        elif allocation.startswith("non-randomi") or (not allocation and NON_RANDOMIZED.search(secondary)):
            out["allocation"] = "non-randomized"   # "N/A: single arm study" stays null, as ClinicalTrials.gov's NA
        model = (txt(design, "interventionalTrialDesign/assignment") or "").lower()
        out["intervention_model"] = INTERVENTION_MODEL.get(model) or INTERVENTION_MODEL.get(secondary)
        out["masking"] = MASKING.get((txt(design, "interventionalTrialDesign/masking") or "").lower())
    elif primary_design == "Observational":
        out["observational_model"] = OBSERVATIONAL_MODEL.get(secondary)
        out["time_perspective"] = TIME_PERSPECTIVE.get(secondary)
    # one purpose only: ISRCTN lists several as equals and doesn't say which is primary. The 2025 form's purposes
    # are ClinicalTrials.gov's list; older trial types share four of its words.
    purposes = ([x.text.strip().lower() for x in all_of(design, "interventionalTrialDesign/purposes/purpose") if x.text]
                or [x.text.strip().lower() for x in all_of(design, "trialTypes/trialType") if x.text])
    out["primary_purpose"] = PURPOSE.get(purposes[0]) if len(purposes) == 1 else None
    return out if any(out.values()) else None


def match_key(registration_id, kind, raw_name, context=""):
    """The join key between a parsed record and the matchers' output: copied exactly from the contract's
    render_ctgov.match_key (contract/match_keys.md), so both registries key their slots the same way."""
    import hashlib
    import unicodedata

    def norm(x):
        return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", x or "")).strip(" ,.;").casefold()
    raw = "\x1f".join([norm(registration_id), kind, norm(raw_name), norm(context)])
    return hashlib.sha1(raw.encode()).hexdigest()


def _matcher(m, reg_id):
    def matched(table, kind, raw, context=""):
        """A matcher's answer for one slot: by match_key, else by printed name (hand-made inputs)."""
        tb = m.get(table) or {}
        k = match_key(reg_id, kind, raw, context)
        return tb[k] if k in tb else tb.get(raw)
    return matched


def _investigators(contacts, sponsor_names, m=None, reg_id=""):
    matched = _matcher(m or {}, reg_id)
    out = []
    for c in contacts:
        if (c.findtext(N + "privacy") or "").strip() != "Public":
            continue  # the trialist asked ISRCTN to keep this contact's details private
        roles = [ROLE[x.text.strip()] for x in all_of(c, "contactTypes/contactType")
                 if x.text and x.text.strip() in ROLE]
        roles = sorted(set(roles), key=list(ROLE_NAME).index)
        name = person_name(txt(c, "forename"), txt(c, "surname"))
        if not roles or not name or name.lower() in sponsor_names:
            continue  # public contacts only (administrators), or an organization named as a contact
        mm = matched("investigators", "investigator", name, "") or {}   # ISRCTN prints no affiliation
        insts = mm.get("institutions", [])
        out.append({"author": mm.get("author") or {"id": None, "display_name": name, "type": None, "orcid": None,
                                                   "observed_orcids": []},
                    "institutions": insts,
                    "countries": sorted({i["country_code"] for i in insts if i.get("country_code")}),
                    "contributor_roles": [vocab("contributor-roles", r, ROLE_NAME[r]) for r in roles],
                    "raw_author_name": name, "raw_affiliation_strings": [], "raw_orcid": orcid(txt(c, "orcid")),
                    "affiliations": []})   # ISRCTN gives a contact's address, never an affiliation
    return out


def _eligibility(p):
    if p is None:
        return None
    sex = txt(p, "gender")
    female = {"All": True, "Both": True, "Female": True, "Male": False}.get(sex)
    male = {"All": True, "Both": True, "Female": False, "Male": True}.get(sex)
    lo_el, hi_el = p.find(N + "lowerAgeLimit"), p.find(N + "upperAgeLimit")
    def raw(e):
        v = (e.get("value") or "").strip() if e is not None else ""
        u = (e.get("unit") or "").strip() if e is not None else ""
        return None if v in ("", "-") else (f"{v} {u}" if u else v)
    amin = years(lo_el.get("value"), lo_el.get("unit")) if lo_el is not None else None
    amax = years(hi_el.get("value"), hi_el.get("unit")) if hi_el is not None else None
    rmin, rmax = raw(lo_el), raw(hi_el)
    stated = rmin is not None or rmax is not None
    parsed = stated and not ((rmin and amin is None) or (rmax and amax is None))
    lo, hi = (amin or 0), (amax if amax is not None else 999)

    if parsed:
        groups = [lo < b and hi >= a for a, b in ((0, 18), (18, 65), (65, 999))]
    elif amin is None and amax is None:   # no usable limit: ISRCTN's age range   # no limits given: ISRCTN's age range, where it names the groups (Mixed, Other: unknown)
        groups = AGE_RANGE.get(txt(p, "ageRange"), [None, None, None])
    else:
        groups = [None, None, None]
    hv = txt(p, "healthyVolunteersAllowed")
    return {"accepts_female": female, "accepts_male": male,
            "accepts_children": groups[0], "accepts_adults": groups[1], "accepts_older_adults": groups[2],
            "accepts_healthy_volunteers": {"true": True, "false": False}.get(hv),
            "minimum_age_years": amin, "maximum_age_years": amax, "raw_minimum_age": rmin, "raw_maximum_age": rmax}


def render(raw, m=None, today=None):
    """The trial record for one ISRCTN registration (contract shape), or None for a record the entity leaves out.

    `m`: the build's match rows (see the module docstring); none gives the registration alone.
    `today` (a date, default today in UTC) fixes the day the status is read for; tests pass one.
    """
    m = m or {}
    today = today or dt.datetime.now(dt.timezone.utc).date()
    root, t, num, contacts, sponsors, _funders = _parse(raw)
    if t.get("isPublished") == "false":
        return None
    desc, design, p = t.find(N + "trialDescription"), t.find(N + "trialDesign"), t.find(N + "participants")

    sd = []
    primary_design = txt(design, "primaryStudyDesign")
    secondary_design = (txt(design, "secondaryStudyDesign") or "").lower()
    allocation = (txt(design, "interventionalTrialDesign/allocation") or "").lower()
    randomized = False
    if primary_design == "Interventional":
        if allocation:
            randomized = allocation.startswith("randomi")
        else:
            randomized = bool(re.search(r"\brandomi", secondary_design)) and not NON_RANDOMIZED.search(secondary_design)
        if randomized:
            sd.append(vocab("study-designs", "randomized-controlled-trial", "Randomized Controlled Trial"))
        sd.append(vocab("study-designs", "clinical-trial", "Clinical Trial"))
    elif primary_design == "Observational":
        sd.append(vocab("study-designs", "observational-study", "Observational Study"))

    interventions_el = all_of(t, "interventions/intervention")
    phase_slugs = []
    for i in interventions_el:
        for s in PHASES.get(txt(i, "phase"), []):
            if s not in phase_slugs:
                phase_slugs.append(s)
    phases = [vocab("trial-phases", s, PHASE_NAME[s]) for s in sorted(phase_slugs, key=list(PHASE_NAME).index)]


    reg_date = day((t.find(N + "isrctn").get("dateAssigned")) or t.get("publicIdentifierDateAssigned"))
    sd_ = day(txt(p, "recruitmentStart"))
    se_ = True if sd_ and txt(p, "recruitmentStartStatusOverride") == "Anticipated" else None
    cd_ = day(txt(design, "overallEndDate"))
    final, target = number(txt(p, "totalFinalEnrolment")), number(txt(p, "targetEnrolment"))
    final, target = final or None, target or None   # ISRCTN prints 0 until a count is given
    enrollment, enr_est = (final, False) if final is not None else ((target, True) if target is not None else (None, None))
    override = txt(design, "overallStatusOverride") or txt(p, "recruitmentStatusOverride")
    stslug, raw_status = status(override, sd_, day(txt(p, "recruitmentEnd")), cd_, final, today)
    st_obj = vocab("trial-statuses", stslug, STATUS_NAME[stslug]) if stslug else None
    results = sorted(day(o.get("dateCreated")) for o in all_of(t, "outputs/output")
                     if o.get("outputType") == "basicresults" and day(o.get("dateCreated")))
    rp_ = results[0] if results else None
    lu_ = day(t.get("lastUpdated"))
    doi_raw = txt(t, "externalRefs/doi")
    doi = f"https://doi.org/{doi_raw.lower()}" if doi_raw and doi_raw.startswith("10.") else None   # as works
    title, sci = txt(desc, "title"), txt(desc, "scientificTitle")

    reg_id = f"isrctn:{num}"
    matched = _matcher(m, reg_id)

    def org(s, kind):
        name = txt(s, "organisation")
        cc = COUNTRY.get(txt(s, "contactDetails/country"))
        inst = matched("sponsors", kind, name) or unmatched_institution(name, SPONSOR_TYPE.get(txt(s, "sponsorType")), cc)
        return {"institution": inst, "raw_institution_name": name}
    named = [s for s in sponsors if txt(s, "organisation")]
    orgs = [org(s, "lead_sponsor" if k == 0 else "collaborator") for k, s in enumerate(named)]
    lead_sponsor, collaborators = (orgs[0] if orgs else None), orgs[1:]
    investigators = _investigators(contacts, {o["raw_institution_name"].lower() for o in orgs}, m, reg_id)

    sites = []
    for c in all_of(t, "participants/trialCentres/trialCentre"):
        name, cc = txt(c, "name"), COUNTRY.get(txt(c, "country"))
        context = (txt(c, "city") or "") + ", " + (txt(c, "country") or "")   # the registry's country name
        inst = (matched("sites", "site", name, context) or unmatched_institution(name, None, cc)) if name else None
        sites.append({"institution": inst,
                      "raw_institution_name": name, "city": txt(c, "city"), "country_code": cc})
    countries = sorted({COUNTRY[x.text.strip()] for x in all_of(t, "participants/recruitmentCountries/country")
                        if x.text and x.text.strip() in COUNTRY} | {s["country_code"] for s in sites if s["country_code"]}
                       | set(m.get("extra_countries", [])))

    interventions, seen = [], set()
    for i in interventions_el if CARRY_INTERVENTIONS else []:
        typ, names = ITYPE.get(txt(i, "interventionType")), txt(i, "drugNames")
        if not typ and not names:
            continue
        if (typ, names) in seen:
            continue
        seen.add((typ, names))
        interventions.append({"display_name": names,
                              "type": vocab("intervention-types", typ, typ.replace("-", " ").capitalize()) if typ else None,
                              "other_names": []})

    reg = {k: None for k in REG_KEYS}
    reg.update(id=f"isrctn:{num}", source=ISRCTN_SOURCE, registration_number=num,
               landing_page_url=f"https://www.isrctn.com/{num}", doi=doi, display_name=title, status=st_obj,
               raw_status=raw_status, registration_date=reg_date, first_posted_date=reg_date,
               start_date=sd_, start_date_precision="day" if sd_ else None, start_date_is_estimated=se_,
               completion_date=cd_, completion_date_precision="day" if cd_ else None,
               enrollment=enrollment, enrollment_is_estimated=enr_est, results_posted_date=rp_, last_updated_date=lu_)
    regs = [reg] + sorted(({**{k: None for k in REG_KEYS}, **r} for r in m.get("extra_registrations", [])),
                          key=lambda r: (r.get("registration_date") or "9999", r["id"]))
    ids = {"openalex": m.get("id", "https://openalex.org/R_TBD"), "isrctn": num}
    ids.update({k: v for k, v in registry_ids(_secondary(t)).items() if k != "isrctn" or v == num})
    ids.update(m.get("ids", {}))
    # The trial's DOI: the primary registration's, else the earliest other registration's that has one.
    tdoi = next((r["doi"] for r in regs if r.get("doi")), None)
    if tdoi:  # works order: openalex, then doi
        ids = {"openalex": ids["openalex"], "doi": tdoi, **{k: v for k, v in ids.items() if k not in ("openalex", "doi")}}
    first_reg = min((r["registration_date"] for r in regs if r.get("registration_date")), default=None)
    first_results = min((r["results_posted_date"] for r in regs if r.get("results_posted_date")), default=None)
    shown = {_norm(title), _norm(sci)}
    alt = list(m.get("alternate_titles", []))
    for r in regs[1:]:
        at = r.get("display_name")
        na = _norm(at)
        if at and not any(na.startswith(x) or x.startswith(na) for x in shown | {_norm(a) for a in alt} if x):
            alt.append(at)

    institutions = {}

    def add_inst(inst, role):
        if inst and inst.get("id"):
            e = institutions.setdefault(inst["id"], dict(inst, roles=[]))
            if role not in e["roles"]:
                e["roles"].append(role)
    if lead_sponsor:
        add_inst(lead_sponsor["institution"], "lead-sponsor")
    for c in collaborators:
        add_inst(c["institution"], "collaborator")
    for inv in investigators:
        for i in inv["institutions"]:
            add_inst(i, "investigator")
    for s in sites:  # last, so a list view that caps institutions at 100 drops only site-only ones
        add_inst(s["institution"], "site")
    by_id = lambda xs: sorted(set(xs), key=lambda w: int(w.rsplit("/", 1)[1][1:]))  # noqa: E731 (hash-stable)
    rw, pw, gw, refw = (by_id(m.get(k, [])) for k in ("results_works", "protocol_works", "registration_works",
                                                       "referenced_works"))
    y = lambda d_: int(d_[:4]) if d_ else None  # noqa: E731
    return {
        "id": ids["openalex"],
        "doi": tdoi,
        "registration_number": num,
        "display_name": clean_title(title),
        "scientific_title": clean_title(sci),
        "acronym": txt(desc, "acronym") or m.get("acronym"),
        "alternate_titles": alt,
        "registration_year": y(first_reg),
        "registration_date": first_reg,
        "ids": ids,
        "secondary_ids": secondary_ids(t, num),
        "primary_registration": reg,
        "study_designs": sd,
        "phases": phases,
        "design_details": design_details(t, primary_design, randomized),
        "status": st_obj,
        "last_known_status": st_obj,
        "status_verified_date": None, "status_verified_date_precision": None,
        "start_year": y(sd_), "start_date": sd_, "start_date_precision": reg["start_date_precision"],
        "start_date_is_estimated": se_,
        "primary_completion_year": None, "primary_completion_date": None,
        "primary_completion_date_precision": None, "primary_completion_date_is_estimated": None,
        "completion_year": y(cd_), "completion_date": cd_, "completion_date_precision": reg["completion_date_precision"],
        "completion_date_is_estimated": None,
        "results_posted_year": y(first_results), "results_posted_date": first_results,
        "enrollment": enrollment,
        "enrollment_is_estimated": enr_est,
        "investigators_count": len(investigators),
        "investigators": investigators,
        "lead_sponsor": lead_sponsor,
        "collaborators": collaborators,
        "sites_count": len(sites),
        "sites": sites,
        "institutions": list(institutions.values()),
        "countries": countries,
        "countries_distinct_count": len(countries),
        "institutions_distinct_count": len(institutions),
        "conditions": [c for c in (txt(x, "description") for x in all_of(t, "conditions/condition")) if c],
        "conditions_mesh": [],   # ISRCTN gives no MeSH terms
        "interventions": interventions,
        "arms": [],
        "primary_outcomes_count": 0,   # outcome measures are CC BY at ISRCTN: never carried
        "primary_outcomes": [],
        "secondary_outcomes_count": 0,
        "secondary_outcomes": [],
        "other_outcomes_count": 0,
        "other_outcomes": [],
        "eligibility": _eligibility(p),
        "cited_by_count": m.get("cited_by_count", 0),
        "primary_topic": None, "topics": [], "keywords": [],
        "mesh": [],
        "registrations_count": len(regs),
        "registrations": regs,
        "sustainable_development_goals": [],
        "awards": sorted(m.get("awards", []), key=lambda a: a["id"]),
        "funders": sorted(m.get("funders", []), key=lambda f: f["id"]),
        "results_works_count": len(rw), "results_works": rw,
        "protocol_works_count": len(pw), "protocol_works": pw,
        "registration_works_count": len(gw), "registration_works": gw,
        "referenced_works_count": len(refw), "referenced_works": refw,
        "counts_by_year": m.get("counts_by_year", []),
        "updated_date": "2027-01-15T03:00:00",
        "created_date": "2027-01-15",
    }


def _norm(s):
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def parse(raw_text, m=None, today=None):
    """One bronze row's raw XML to (study, record or None, slots), as ctgov_parse.parse: the silver build's interface.
    The study is the record after the fetch's allowlist runs again (fail closed on anything new)."""
    import isrctn_harvest   # beside this file, here and on Spark workers (silver bundles both)
    study = ET.tostring(isrctn_harvest.clean(ET.fromstring(raw_text)), encoding="unicode")
    return study, render(study, m, today=today), slots(study)


def slots(study):
    """Silver's typed facts for the matching and link lanes (silver.SLOTS_SCHEMA), positions as ISRCTN prints them.
    record_index: the item's place in the rendered record's list (None when the record leaves it out)."""
    root, t, num, contacts, sponsors, funders = _parse(study)
    named = [s for s in sponsors if txt(s, "organisation")]
    lead = named[0] if named else None
    sponsor_names = {txt(s, "organisation").lower() for s in named}
    officials, kept = [], 0
    for i, c in enumerate(contacts):
        roles = [x.text.strip() for x in all_of(c, "contactTypes/contactType") if x.text and x.text.strip() in ROLE]
        name = person_name(txt(c, "forename"), txt(c, "surname"))
        keep = (txt(c, "privacy") == "Public" and bool(roles) and bool(name) and name.lower() not in sponsor_names)
        if not name or txt(c, "privacy") != "Public":
            continue   # a contact ISRCTN keeps private never reaches silver
        officials.append({"position": i, "raw_author_name": name, "role": ", ".join(sorted(set(roles))) or None,
                          "affiliation": None, "record_index": kept if keep else None,
                          "raw_orcid": orcid(txt(c, "orcid"))})
        kept += keep
    sites = []
    for i, c in enumerate(all_of(t, "participants/trialCentres/trialCentre")):
        sites.append({"position": i, "raw_institution_name": txt(c, "name"), "city": txt(c, "city"),
                      "state": txt(c, "state"), "zip": None, "country": txt(c, "country"),
                      "country_code": COUNTRY.get(txt(c, "country")), "lat": None, "lon": None,
                      "recruitment_status": None})
    secondary = []
    for v, ty in _secondary(t):
        got = registry_ids([(v, ty)]) if not GRANT_TYPE.search(ty or "") else {}
        k, n = next(iter(got.items())) if got else (None, None)
        secondary.append({"id": v, "type": ty, "domain": None, "link": None, "registry": k, "number": n})
    refs = []
    for o in all_of(t, "outputs/output"):
        link = o.find(N + "externalLink")
        pmid, doi = _link(link.get("url")) if link is not None and link.get("url") else (None, None)
        if pmid or doi:
            refs.append({"pmid": pmid, "doi": doi, "type": o.get("outputType"), "citation": None})
    return {
        "study_type": txt(t, "trialDesign/primaryStudyDesign"),
        # ror / raw_orcid / funders: explicit ids ISRCTN gives (ClinicalTrials.gov gives none: null or empty there)
        "lead_sponsor": ({"raw_institution_name": txt(lead, "organisation"), "class": txt(lead, "sponsorType"),
                          "ror": _ror(txt(lead, "rorId"))} if lead is not None else None),
        "collaborators": [{"position": i, "raw_institution_name": txt(s, "organisation"), "class": txt(s, "sponsorType"),
                           "record_index": i - 1, "ror": _ror(txt(s, "rorId"))} for i, s in enumerate(named) if i > 0],
        "funders": [{"position": i, "raw_funder_name": txt(f, "name")} for i, f in enumerate(funders) if txt(f, "name")],
        "officials": officials,
        "sites": sites,
        "secondary_ids": secondary,
        "references": refs,
        "has_results": any(o.get("outputType") == "basicresults" for o in all_of(t, "outputs/output")),   # as results_posted_date
    }


def _ror(s):
    """ISRCTN's rorId as https://ror.org/<id>, or None."""
    mt = re.search(r"(0[a-z0-9]{6}\d{2})\s*$", s or "")
    return f"https://ror.org/{mt.group(1)}" if mt else None


def _link(url):
    """(pmid, doi) named by a publication URL, either may be None."""
    u = urllib.parse.unquote(url or "")
    host = (urllib.parse.urlparse(u).hostname or "").lower()
    pm = None
    if host == "ncbi.nlm.nih.gov" or host.endswith(".ncbi.nlm.nih.gov"):
        pm = re.search(r"(?:pubmed\.ncbi\.nlm\.nih\.gov/|/pubmed/)(\d{1,9})(?:[/?#]|$)|[?&]term=(\d{5,9})(?:$|[&#\[])", u)
    d = re.search(r"(?<![0-9.])(10\.\d{4,9}/[^\s?#]+)", u)
    doi = None
    if d:
        doi = d.group(1).rstrip("/.,;")
        while doi.endswith(")") and doi.count(")") > doi.count("("):   # a wrapper's ")", not the DOI's own
            doi = doi[:-1].rstrip("/.,;")
        doi = re.sub(r"/(?:full|abstract|pdf|epdf|fulltext|html)$", "", doi, flags=re.I).lower()
    return (pm.group(1) or pm.group(2) if pm else None), doi


def extras(raw):
    """Silver-only facts for the other lanes: raw identifiers and typed links, never served as they are."""
    root, t, num, contacts, sponsors, funders = _parse(raw)
    secondary = [{"id": v, "type": ty} for v, ty in _secondary(t)]
    refs = []
    for o in all_of(t, "outputs/output"):
        link = o.find(N + "externalLink")
        url = link.get("url") if link is not None else None
        if not url:
            continue
        pmid, doi = _link(url)
        refs.append({"type": o.get("outputType"), "url": url, "pmid": pmid, "doi": doi,
                     "peer_reviewed": {"true": True, "false": False}.get(o.get("peerReviewed")),
                     "date": day(o.get("dateCreated"))})
    return {
        "secondary_ids": secondary,
        "registry_ids": registry_ids(_secondary(t)),
        "registry_ids_all": registry_ids(_secondary(t), every=True),
        "grant_ids": [s for s in secondary if GRANT_TYPE.search(s["type"] or "")],
        "references": refs,
        "publication_stage": txt(t, "results/publicationStage"),
        "funders": [{"name": txt(f, "name")} for f in funders if txt(f, "name")],
        "sponsors": [{"name": txt(s, "organisation"), "ror": txt(s, "rorId"), "type": txt(s, "sponsorType"),
                      "commercial": txt(s, "commercialStatus")} for s in sponsors if txt(s, "organisation")],
        "sites": [{"name": txt(c, "name"), "rts_id": txt(c, "rtsId"), "city": txt(c, "city"),
                   "country": txt(c, "country")} for c in all_of(t, "participants/trialCentres/trialCentre")],
        "contacts": [{"name": person_name(txt(c, "forename"), txt(c, "surname")), "orcid": orcid(txt(c, "orcid")),
                      "types": [x.text for x in all_of(c, "contactTypes/contactType") if x.text],
                      "privacy": txt(c, "privacy")} for c in contacts if txt(c, "privacy") == "Public"],
        "disease_class": [x for x in (txt(c, "diseaseClass1") for c in all_of(t, "conditions/condition")) if x],
        "primary_study_design": txt(t, "trialDesign/primaryStudyDesign"),
        "secondary_study_design": txt(t, "trialDesign/secondaryStudyDesign"),
        "iras": txt(t, "externalRefs/irasNumber"),
    }
