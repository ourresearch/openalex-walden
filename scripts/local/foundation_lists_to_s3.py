#!/usr/bin/env python3
"""Six foundations' own published grant lists -> one JSON-lines file each, for frozen rows of notebooks/awards/sources.csv.

  source                     funder        page read                                              what it gives
  azrieli_fellows_science    F4320323139   azrielifoundation.org fellows directory, science grants  person, institution, field or title
  brinson_grant_lists        F4320306261   brinsonfoundation.org yearly grant-list PDFs            grantee, purpose, amount, fellow
  dana_grants_database       F4320306305   dana.org WordPress feed (/wp-json/wp/v2/grant)          grantee, purpose, amount, years
  curci_research_grants      F4320311953   curcifoundation.org yearly research-grant pages         person, institution, title
  moody_foundation_grants    F4320306435   moodyf.org/grants/                                      grantee, purpose, amount, year
  manton_grant_database      F4320317671   mantonfoundation.org/grant-database ("a sample")        grantee, purpose, amount, year

None publishes a grant number, so none is written: the mapping keys each row on `key` (built from the row, stable on a re-read).
Every value is the foundation's own; a value it doesn't publish is an empty string. Pages are fetched one at a time, at the
crawl delay the site asks for. The PDFs need pymupdf.

Usage: foundation_lists_to_s3.py fetch DIR      save the pages under DIR
       foundation_lists_to_s3.py build DIR      DIR/out/<source>.jsonl from the saved pages, with counts
       foundation_lists_to_s3.py upload DIR     put them in S3 (refuses to replace an object that differs)
"""
import hashlib, html, json, re, sys, time, urllib.request
from collections import Counter
from pathlib import Path

UA = {'User-Agent': 'Mozilla/5.0 (compatible; OpenAlex grant lists; +https://openalex.org)'}
FIELDS = 'source key funder_id title org given family country amount currency start_year end_year funding_type scheme url co_leads'.split()
S3 = {'azrieli_fellows_science': 'azrieli', 'brinson_grant_lists': 'brinson', 'dana_grants_database': 'dana',
      'curci_research_grants': 'curci', 'moody_foundation_grants': 'moody_foundation', 'manton_grant_database': 'manton'}
SCIENCE = {  # page: (competition name, year of its request for applications: goes in the scheme, as the site gives no award year)
    'back-on-track-from-covid-19': ('Back on Track from COVID-19', '2020'),
    'rna-and-the-brain': ('RNA and the Brain', '2020'),
    'neuroimmune-system-and-brain-development': ('The Neuroimmune System and Brain Development', '2021'),
    'new-ideas-to-advance-knowledge-in-neurodevelopment': ('New Ideas to Advance Knowledge in Neurodevelopment', '2022')}
BRINSON = {'2025': '2026/05/2025', '2024': '2025/10/2024', '2023': '2025/10/2023'}
ISRAEL = {'Hebrew University of Jerusalem', 'Tel Aviv University', 'Technion', 'Weizmann Institute', 'Ben-Gurion University',
          'University of Haifa', 'Bar-Ilan University', 'Reichman University'}
PARTICLES = {'van', 'von', 'de', 'der', 'den', 'da', 'di', 'del', 'la', 'le', 'ben', 'bar', 'el', 'al'}


def pages():
    """(file, url, seconds to wait after it)"""
    yield 'azrieli_directory.html', 'https://azrielifoundation.org/fellows/directory/', 2
    for p in SCIENCE:
        yield f'azrieli_{p}.html', f'https://azrielifoundation.org/sciencegrants/{p}/', 2
    for y, p in BRINSON.items():
        yield f'brinson_{y}.pdf', f'https://brinsonfoundation.org/wp-content/uploads/{p}_Grant-List.pdf', 2
    for n in (1, 2):
        yield f'dana_{n}.json', f'https://dana.org/wp-json/wp/v2/grant?per_page=100&page={n}', 2
    for y in range(2020, 2027):
        yield f'curci_{y}.html', f'https://curcifoundation.org/research-grants/{y}-research-grants/', 2
    for n in range(1, 22):
        yield f'moody_{n}.html', f'https://moodyf.org/grants/page/{n}/', 10
    for n in range(1, 57):
        yield f'manton_{n}.html', f'https://mantonfoundation.org/grant-database?c8fd313f_page={n}', 1


def fetch(d):
    d.mkdir(parents=True, exist_ok=True)
    for name, url, wait in pages():
        if (d / name).exists():
            continue
        for attempt in range(4):
            try:
                body = urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60).read()
                break
            except Exception as e:
                print('retry', name, e, flush=True)
                time.sleep(15 * (attempt + 1))
        else:
            raise SystemExit(f'could not fetch {url}')
        (d / name).write_bytes(body)
        print(name, len(body), flush=True)
        time.sleep(wait)


def clean(s):
    s = html.unescape(html.unescape(re.sub(r'<[^>]+>', ' ', s or '')))
    return re.sub(r'\s+', ' ', s.replace('​', '').replace('\xa0', ' ')).strip()


def name_parts(full):
    """'N. Luisa Hiller' -> ('N. Luisa', 'Hiller'); nicknames in brackets stay with the given name; degrees go."""
    full = re.sub(r'\s*,\s*(M\.?D\.?|Ph\.?D\.?|D\.?Phil\.?|Pharm\.?D\.?)\.?(?=\s*(,|$))', '', clean(full)).strip(' ,')
    full = re.sub(r'^(Dr|Prof)\.? ', '', full)
    w = full.split(' ')
    i = len(w) - 1
    while i > 1 and w[i - 1].lower() in PARTICLES:
        i -= 1
    return ' '.join(w[:i]), ' '.join(w[i:])


def norm(*parts):
    return '|'.join(re.sub(r'[^a-z0-9]+', ' ', clean(p).lower()).strip() for p in parts)


def row(funder, key, title, **kw):
    r = dict.fromkeys(FIELDS, '')
    r.update(funder_id=funder, key=key, title=clean(title), currency='USD' if kw.get('amount') else '', co_leads='[]')
    r.update({k: v for k, v in kw.items() if v is not None})
    return r


def number_repeats(rows):
    """Two grants alike in every published field get ' #2' on the second's key."""
    seen = Counter()
    for r in rows:
        seen[r['key']] += 1
        if seen[r['key']] > 1:
            r['key'] += f" #{seen[r['key']]}"
    return rows


def label(purpose, org):
    """A purpose that says nothing alone ('General Support', 'Operations') is shown with its grantee."""
    purpose = clean(purpose)
    return f'{purpose}: {org}' if len(purpose) < 30 else purpose


def azrieli(d):
    s, out = (d / 'azrieli_directory.html').read_text(), []
    parts = re.split(r'<h2 class="title">\s*(\d{4}-\d{4})\s*</h2>', s)
    for cohort, block in zip(parts[1::2], parts[2::2]):
        for card in block.split('<div class="fellow">')[1:]:
            name = clean(re.search(r'class="name">(.*?)</div>', card, re.S)[1])
            pos = [clean(x) for x in re.findall(r'<span class="position">(.*?)</span>', card, re.S)]
            kind = next((p for p in pos if p in ('Graduate Studies', 'International Postdoctoral', 'Early Career Faculty',
                                                 'International Visiting PhD')), '')
            inst = next((p for p in pos if p in ISRAEL), '')
            field = next((p for p in pos if p and p not in (kind, inst)), '')
            link = re.search(r'href="(https://azrielifoundation\.org/fellows-profile/[^"]+)"', card)
            given, family = name_parts(name)
            fellowship = {'Graduate Studies': 'Graduate Fellowship', 'International Postdoctoral': 'International Postdoctoral Fellowship',
                          'Early Career Faculty': 'Early Career Faculty Fellowship',
                          'International Visiting PhD': 'International Visiting PhD Fellowship'}.get(kind, 'Fellowship')
            out.append(row('F4320323139', norm('fellow', name, cohort), f'Azrieli {fellowship}' + (f', {field}' if field else '') + f': {name}',
                           org=inst, given=given, family=family, country='Israel' if inst else '', start_year=cohort[:4], funding_type='fellowship',
                           scheme=f'Azrieli Fellows Program: {fellowship}', url=link[1] if link else 'https://azrielifoundation.org/fellows/directory/'))
    for page, (comp, year) in SCIENCE.items():
        t = re.sub(r'(?i)<(br|/p|/div|/li|/h\d)[^>]*>', '\n', re.sub(r'(?s)<!--.*?-->|<(script|style)[^>]*>.*?</\1>', '', (d / f'azrieli_{page}.html').read_text()))
        t = t[re.search(r'Awardee Details|>\s*[^<]*Awardees\s*<', t).end():]
        t = t[:t.index('Have information about')]
        lines = [clean(x) for x in t.split('\n')]
        for g in science_rows(page, [x for x in lines if x and not re.fullmatch(r'(Scientific|Non-technical) Summary|\W+', x)]):
            lead, inst, co, title = g
            given, family = name_parts(lead)
            out.append(row('F4320323139', norm('science', comp, lead, title), title, org=inst, given=given, family=family, country='Canada' if inst else '',
                           funding_type='research', scheme=f'Azrieli Science Grants: {comp} ({year} request for applications)',
                           url=f'https://azrielifoundation.org/sciencegrants/{page}/',
                           co_leads=json.dumps([dict(zip(('given', 'family', 'org'), (*name_parts(n), o))) for n, o in co], ensure_ascii=False)))
    return number_repeats(out)


def science_rows(page, lines):
    """(lead, institution, [(co-lead, institution)], title) per awardee; the four competition pages use three layouts."""
    text = '\n'.join(lines)
    if page == 'back-on-track-from-covid-19':          # name / institution / title
        rows = []
        for i in range(0, len(lines) - 2, 3):
            lead, partners = lead_and_partner(lines[i])
            rows.append((lead, lines[i + 1], [(p, lines[i + 1]) for p in partners], lines[i + 2]))
        return rows
    if page == 'rna-and-the-brain':                    # name / institution / 'Grant title:' / 'Description:'
        found = re.findall(r'([^\n]+)\n([^\n]+)\nGrant title ?: ?([^\n]+)\nDescription', text)
        return [(lead_and_partner(n)[0], i, [(p, i) for p in lead_and_partner(n)[1]], t) for n, i, t in found]
    out = []                                           # 'Principal investigator: name, institution' / 'Co-PI: ...' / 'Grant title: ...'
    for block in re.split(r'Principal investigator\s*:', text)[1:]:
        head, rest = re.split(r'Grant title\s*:', block, maxsplit=1)
        who = re.split(r'Co-(?:PIs?|investigators?)\s*:', head)
        people = [clean(re.sub(r'\((left|right)\)', '', w)).strip(' ,') for w in who]
        lead, _, inst = people[0].partition(',')
        co = []
        for w in people[1:]:
            if page.startswith('new-ideas'):           # names only
                co += [(x.strip(), '') for x in w.split(',')]
            else:
                n, _, o = w.partition(',')
                co.append((n.strip(), o.strip()))
        out.append((lead.strip(), inst.strip(), co, clean(re.split(r'\nDescription', rest)[0])))
    return out


def lead_and_partner(s):
    names = [clean(x) for x in re.split(r' and ', s)]
    return names[0], names[1:]


ORDINAL = {w: n for n, w in enumerate('first second third fourth fifth sixth'.split(), 1)}
COUNT = {w: n for n, w in enumerate('one two three four five six seven'.split(), 1)}


# a grantee's unit is printed on its own line under the grantee: a comma keeps the two apart
HOSTS = ('Association of Universities for Research in Astronomy', 'California Institute of Technology', 'Carnegie Institution for Science',
         'Columbia University', 'Cornell University', 'Harvard University', 'Montana State University', 'Northwestern University', 'Science Philanthropy Alliance',
         'Shirley Ryan AbilityLab', 'University of Arizona Foundation', 'University of California, Davis', 'University of California, Los Angeles',
         'University of Chicago', 'University of Utah', 'Wesleyan University', 'Smithsonian Astrophysical Observatory')
PAIR = re.compile(r"""\ ?(?:(?P<nth>First|Second|Third|Fourth|Fifth|Sixth)\ payment\ of\ an?\ (?P<years>\w+)-year\s(?:cumulative\ )?
                      \$(?P<total>[\d,.]+)(?P<million>\ million)?\ grant\ ?)?
                      (?P<purpose>.*?)\ ?\$(?P<paid>[\d,]{3,})(?![\d,])[\^#*]*(?!\ ?(?:grant|million))(?:\ \((?:to\ be\ )?paid\ in\ (?P<when>\d{4})\))?""", re.X)


def brinson(d):
    """A multi-year grant is listed again each year it is paid: one row per grant, with its total and its first and last year."""
    import pymupdf
    from difflib import SequenceMatcher
    rows, skipped, payments = [], [], Counter()
    for year in sorted(BRINSON):
        section = ''
        for page in list(pymupdf.open(d / f'brinson_{year}.pdf'))[1:]:   # page 1 sums the grants on the other pages
            blocks = [[clean(l) for l in b[4].split('\n') if clean(l)] for b in page.get_text('blocks')]
            heads = [''.join(''.join(b).split()) for b in blocks if b]
            section = next((n for h in heads for k, n in SECTIONS if k in h and '$' not in h and len(h) < 60), section)
            for b in blocks:
                place = next((i for i, l in enumerate(b) if re.fullmatch(r"[^$•]+, [A-Z]{2}( \| [^$]+, [A-Z]{2})?", l)), 0)
                if not place:
                    continue
                org = re.sub(r'^The (?=University )', '', clean(' '.join(b[:place])))
                org = 'Stanford University' if 'Years Two and Three' in org else org      # one fellowship that moved from Chicago after year one
                org = next((f'{h}, {org[len(h):].strip()}' for h in HOSTS if org.startswith(h + ' ') and org != 'University of Chicago Medicine'), org)
                rest = clean(' '.join(b[place + 1:]).replace('- ', '-')) if section.startswith('Brinson P') else clean(' '.join(b[place + 1:]))
                fellow = re.search(r'(?:Brinson Prize )?Fellow: (.+)$', rest)
                rest = rest[:fellow.start()] if fellow else rest
                pairs = [m for m in PAIR.finditer(rest)]
                if not pairs or 'Previously awarded' in rest:
                    skipped.append((year, org, rest[:60]))
                    continue
                for m in pairs:                                                          # one block may hold two grants
                    paid = int(m['when'] or year)
                    if not m['when']:
                        payments[year] += int(m['paid'].replace(',', ''))
                    start = paid - ORDINAL[m['nth'].lower()] + 1 if m['nth'] else paid
                    end = start + COUNT[m['years'].lower()] - 1 if m['nth'] else paid
                    total = str(int(float(m['total'].replace(',', '')) * (1000000 if m['million'] else 1))) if m['nth'] else m['paid'].replace(',', '')
                    given, family = name_parts(fellow[1]) if fellow else ('', '')
                    purpose = clean(re.sub(r'\(one-year payment\)|\(two grants\)', '', m['purpose']))
                    new = row('F4320306261', '', label(purpose, org), org=org, given=given, family=family, country='United States', amount=total,
                              start_year=str(start), end_year=str(end), funding_type='fellowship' if fellow else 'grant', scheme=section,
                              url='https://brinsonfoundation.org/')
                    same = next((r for r in rows if r['org'] == org and r['start_year'] == new['start_year'] and r['listed'] != year and (
                                 (family and r['family'] == family) or (not family and r['amount'] == total and
                                  SequenceMatcher(None, norm(r['purpose']), norm(purpose)).ratio() > .6))), None)
                    if same:                                                             # the same grant, listed again: the newest wording stays
                        same.update({k: v for k, v in new.items() if k != 'key'}, listed=year, purpose=purpose)
                    else:
                        rows.append(dict(new, key='brinson|' + norm(org, family or purpose, str(start), total), listed=year, purpose=purpose))
    print('brinson: paid by list year', dict(payments), '\nbrinson: listed with no payment that year, not written:', len(skipped), skipped)
    for r in rows:
        del r['listed'], r['purpose']
    return number_repeats(rows)


SECTIONS = [('Grants–Education', 'Education'), ('ScientificResearch', 'Scientific Research'), ('PostdoctoralFellowships', 'Brinson Postdoctoral Fellowships'),
            ('BrinsonPrizeFellowships', 'Brinson Prize Fellowships'), ('CatalystGrants', 'Catalyst Grants'), ('EndorsementGrants', 'Endorsement Grants'),
            ('BoardSpecialInterest', 'Board Special Interest Grants'), ('OtherGrants', 'Other Grants')]


def dana(d):
    out = []
    for n in (1, 2):
        for g in json.loads((d / f'dana_{n}.json').read_text()):
            m = g['meta']
            amount = re.sub(r'[,$\s]', '', m['amount'] or '')
            program = next((t['name'] for ts in (g['taxonomies'] or {}).values() for t in ts), '')
            org = clean(g['title'])
            out.append(row('F4320306305', f"dana|{g['ID']}", clean(m['short_description']) or org, org=org, amount=amount if re.fullmatch(r'\d+(\.\d+)?', amount) else '',
                           start_year=m['start_year'], end_year=m['end_year'], funding_type='grant', scheme=clean(program), url=g['url']))
    return out


def curci(d):
    out = []
    degree = r"(?:, (?:M\.D\.?|Ph\.D\.?|D\.Phil\.?))+(?: \(Deceased\))? ?, "
    for y in range(2020, 2027):
        t = re.sub(r'(?s)<(script|style)[^>]*>.*?</\1>', '', (d / f'curci_{y}.html').read_text())
        t = clean(t)
        t = t[t.rindex(f'{y} Research Grants ', 0, re.search(degree, t).start()):]
        marks = list(re.finditer(degree, t))
        for i, m in enumerate(marks):
            before = t[marks[i - 1].end() if i else 0:m.start()]
            who = re.search(r"((?:[^\W\d_][\w.’'\-]* ){1,4}[^\W\d_][\w’'\-]*)$", re.split(r'Research Grants |Profile |Remembering Marcel Bruchez |(?<=\w\w)[.?!] (?=[^\W\d_][\w.’\'\-]* )', before)[-1])[1]
            after = t[m.end():marks[i + 1].start() if i + 1 < len(marks) else len(t)]
            inst, _, title = after.partition(':')
            title = re.split(r' Profile\b| Remembering ', title)[0]
            if i + 1 < len(marks) and ' Profile' not in after and ' Remembering ' not in after:
                title = title[:title.rindex(re.split(r'[.?!] ', title)[-1])]
            given, family = name_parts(who)
            out.append(row('F4320311953', norm('curci', who, str(y)), title, org=clean(inst), given=given, family=family, country='United States',
                           start_year=str(y), funding_type='research', scheme='Curci Research Grants',
                           url=f'https://curcifoundation.org/research-grants/{y}-research-grants/'))
        assert len(marks) == sum(r['start_year'] == str(y) for r in out)
    return number_repeats(out)


def moody(d):
    out = []
    for n in range(1, 22):
        s = (d / f'moody_{n}.html').read_text()
        for card in s.split('facetwp=true')[1:]:
            org = re.search(r'<h4 class="x-text-content-text-primary">(.*?)</h4>', card, re.S)
            vals = [clean(x) for x in re.findall(r'<div class="x-text x-content [^"]*">(.*?)</div>', card, re.S)]
            if not org or len(vals) < 4:
                print('moody: odd card', n, vals[:5]); continue
            place, amount, year, purpose = vals[:4]
            area = re.search(r'm5\w+-4 ([A-Z][A-Za-z &;-]*)"', card)
            org, amount = clean(org[1]), re.sub(r'[,$\s]', '', amount)
            out.append(row('F4320306435', norm('moody', org, purpose, year, amount), label(purpose, org) if purpose else f'Grant to {org}', org=org, country='United States' if re.search(r'(, | )(TX|Texas)\b', place) else '',
                           amount=amount if re.fullmatch(r'\d+(\.\d+)?', amount) else '', start_year=year, funding_type='grant',
                           scheme=clean(area[1]).title() if area else '', url='https://moodyf.org/grants/'))
    return number_repeats(out)


def manton(d):
    out = []
    for n in range(1, 57):
        for card in (d / f'manton_{n}.html').read_text().split('class="grant-collection-item w-dyn-item"')[1:]:
            get = lambda p: clean((re.search(p, card, re.S) or ['', ''])[1])
            org, purpose, year = get(r'itemTitle" class="[^"]*">(.*?)</div>'), get(r'<p class="grant-item-blurb">(.*?)</p>'), get(r'field="Year" class="[^"]*">(.*?)</div>')
            area, place = get(r'field="Focus Area" class="[^"]*">(.*?)</div>'), get(r'field="Geographic Area" class="[^"]*">(.*?)</div>')
            amount = re.sub(r'[,$\s]', '', get(r'<div class="focus-area-tag">(\$[^<]*)</div>'))
            out.append(row('F4320317671', norm('manton', org, purpose, year, amount), label(purpose, org) if purpose else f'Grant to {org}', org=org, country='' if place in ('', 'International') else 'United States',
                           amount=amount if re.fullmatch(r'\d+(\.\d+)?', amount) else '', start_year=year, funding_type='grant', scheme=area, url='https://www.mantonfoundation.org/grant-database'))
    return number_repeats(out)


BUILD = {'azrieli_fellows_science': azrieli, 'brinson_grant_lists': brinson, 'dana_grants_database': dana,
         'curci_research_grants': curci, 'moody_foundation_grants': moody, 'manton_grant_database': manton}


def build(d):
    (d / 'out').mkdir(exist_ok=True)
    for source, make in BUILD.items():
        rows = [dict(r, source=source) for r in make(d)]
        keys = Counter(r['key'] for r in rows)
        bad = [r for r in rows if not r['title'] or not r['key'] or (r['start_year'] and not re.fullmatch(r'(19|20)\d\d', r['start_year']))]
        assert max(keys.values()) == 1, [k for k, v in keys.items() if v > 1][:5]
        text = ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in sorted(rows, key=lambda r: r['key']))
        (d / 'out' / f'{source}.jsonl').write_text(text)
        fill = {f: sum(bool(r[f]) and r[f] != '[]' for r in rows) for f in FIELDS[3:]}
        print(f'\n{source}: {len(rows)} rows, {len(bad)} bad {bad[:2]}, sha256 {hashlib.sha256(text.encode()).hexdigest()}\n  filled {fill}')
        print('  years', dict(sorted(Counter(r['start_year'] for r in rows).items())))


def upload(d):
    import boto3
    from botocore.exceptions import ClientError
    s3 = boto3.client('s3')
    for source, folder in S3.items():
        body, key = (d / 'out' / f'{source}.jsonl').read_bytes(), f'awards/{folder}/{source}.jsonl'
        try:
            old = s3.get_object(Bucket='openalex-ingest', Key=key)['Body'].read()
        except ClientError as e:
            if e.response['Error']['Code'] not in ('NoSuchKey', '404'):
                raise
            s3.put_object(Bucket='openalex-ingest', Key=key, Body=body, ContentType='application/x-ndjson')
            old = s3.get_object(Bucket='openalex-ingest', Key=key)['Body'].read()
        print(key, len(body), 'same in S3' if old == body else 'DIFFERS: not replaced')


if __name__ == '__main__':
    {'fetch': fetch, 'build': build, 'upload': upload}[sys.argv[1]](Path(sys.argv[2]))
