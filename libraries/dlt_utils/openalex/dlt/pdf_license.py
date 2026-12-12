"""oxjob 3362: the licence a PDF states for ITSELF, read from its GROBID TEI (replaces a substring match over the whole file).

`pdf_license(xml)` reads only the text around licence words and answers with a licence when the paper's own rights
statement is there ("This is an open access article under the CC BY license", "(c) 2024 The Authors, CC-BY", "This article
is a U.S. Government work and is in the public domain", "Dentistry, an open access journal"). A mention of something
else's licence (a figure credit, a cited report, a data set, a publisher's general terms, "HCC by inducing", "open access
gastroscopy", a repository's cover page) gives nothing.

The text is first rewritten as plain words separated by one space, with each licence name as one token (xccbync, xcczero,
openaccess, publicdomain, oalabel), because GROBID glues, splits and hyphenates words. Every rule then reads words.
"""
import html
import re
import unicodedata

# ---------------------------------------------------------------- 1. the text around licence words
_TRIGGER = re.compile(
    r"creative[\s\-]{0,3}com[\s\-]{0,3}mons|(?<![a-z0-9])c\.?\s?c\.?[\s_\-]{0,3}(?:b\s?y|0|zero|attribution|licen[sc]e)(?![a-z])|"
    r"licen[sc]e\s?s?/(?:by|publicdomain)|open[\s\-]{0,3}access|open[\s\-]{0,3}choice|public[\s\-]{0,3}domain|no rights reserved|"
    r"government licen[cs]e|userlicen[cs]e|authorchoice|oapa\.html|oa_license|"
    r"(?:acceso|acesso|accesso) (?:abierto|aberto|aperto)", re.I)
_BEFORE, _AFTER, _MAX_TRIGGERS = 900, 1300, 41
_LINK = re.compile(r'target="(https?:[^"]{0,300})"')
_BLOCK = re.compile(r"</?(?:p|head|note|div|figDesc|figure|biblStruct|label|title|cell|idno|term|abstract|keywords)\b")
_SPACED = re.compile(r"(?<!\S)\S(?: \S){9,}(?!\S)")


_CLOSE = {"</biblStruct>": " ‖ xrefclose ‖ ", "</figure>": " ‖ xfigclose ‖ "}


def segments(xml):
    """The raw TEI around each licence word, overlapping windows merged."""
    out = []
    for n, m in enumerate(_TRIGGER.finditer(xml)):
        if n == _MAX_TRIGGERS:
            break
        s, e = max(0, m.start() - _BEFORE), m.start() + _AFTER
        if out and s <= out[-1][1]:
            out[-1][1] = e
        else:
            out.append([s, e])
    return [xml[s:e] for s, e in out]


def clean(raw):
    """Markup out (a link's address and block edges stay), entities decoded, letter-spaced lines closed up."""
    first = raw.find(">")
    if 0 <= first < 400 and "<" not in raw[:first]:  # the window starts inside a tag
        raw = raw[first + 1:]

    def tag(m):
        x = m.group(0)
        if "target=" in x:
            return " " + " ".join(_LINK.findall(x)) + " "
        if x.startswith("<biblStruct") and "xml:id" in x:
            return " ‖ xrefopen ‖ "
        if x.startswith("<figure"):
            return " ‖ xfigopen ‖ "
        return _CLOSE.get(x) or (" ‖ " if _BLOCK.match(x) else " ")
    raw = re.sub(r"</biblStruct>(?=\s*</sourceDesc>)", " ", raw)  # the paper's own header entry
    t = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]*(?:>|$)", tag, raw))).strip()
    return _SPACED.sub(lambda m: m.group(0).replace(" ", ""), t)


# ---------------------------------------------------------------- 2. plain words, licence names as tokens
_S = r"[\W_]{0,4}"
_ATTR = (r"(?:attributions?|atribuci[oó]n|reconocimiento|reconeixement|atribui[cç][aã]o|attribuzione|namensnennung|paternit[eé]|"
         r"naamsvermelding|uznanie\W{0,3}autorstwa|erk[aä]nnande|navngivelse|nimeä|atıf|атрибуц\w*|[сc]\W?указанием\W{1,3}авторства|"
         r"(?:із\W{1,3})?зазначення\w?\W{1,3}авторства|表示|署名|저작자표시)")
_NC = (r"(?:n\W{0,2}on\W{0,3}commerciale?|no\W{0,3}comercial|n[aã]o\W{0,3}comercial|nicht\W{0,3}kommerziell|pas\W{0,3}d\W{0,3}utilisation\W{0,3}commerciale|"
       r"użycie\W{0,3}niekomercyjne|niet\W{0,3}commercieel|gayri\W{0,3}ticari|icke\W{0,3}kommersiell|ikke\W{0,3}kommersiell|некоммерч\w*|некомерц\w*|非営利|非商业性使用|非商業性|비영리|nc(?![a-z]))")
_ND = (r"(?:n\W{0,2}o\W{0,3}n?\W{0,2}deriv\w*|sin\W{0,3}obras?\W{0,3}derivadas?|sinderivad\w*|sem\W{0,3}deriva\w*|n[aã]o\W{0,3}deriva\w*|keine\W{0,3}bearbeitung\w*|pas\W{0,3}de\W{0,3}modification|"
       r"non\W{0,3}opere\W{0,3}derivate|bez\W{0,3}utworów\W{0,3}zależnych|geen\W{0,3}afgeleide\w*|türetilemez|без\W{0,3}производн\w*|без\W{0,3}похідн\w*|改変禁止|禁止演绎|禁止改作|변경금지|nd(?![a-z]))")
_SA = (r"(?:share\W{0,3}alike|compartir\W{0,3}igual|compartilha\w*\W{0,3}igual|weitergabe\W{0,3}unter\W{0,3}gleichen|partage\W{0,3}dans\W{0,3}les|"
       r"condividi\W{0,3}allo|na\W{0,3}tych\W{0,3}samych|gelijk\W{0,3}delen|aynı\W{0,3}lisansla|継承|相同方式共享|동일조건변경허락|sa(?![a-z]))")
_COMMONS = r"creative[\s\-]{0,3}com[\s\-]{0,3}m?ons?"
_CC = re.compile(
    rf"{_COMMONS}\s?\.?\s?org\s?/?\s?licen[sc]e\s?s?\s?/?\s?by(?P<u>(?:[\W_]{{0,3}}(?:n\s?c|n\s?d|s\s?a)){{0,2}})(?![a-z]|[\W_]{{0,2}}n\d)"
    r"|(?<![a-z0-9])c\s?c[\W_]{0,3}(?:igo\W{0,3})?(?:\d\W\d\W{0,3})?(?:li[cz]en[sczt]\w*\W{0,3})?b\s?y(?P<s>(?:[\W_]{0,3}(?:nc|nd|sa)){0,2})(?![a-z])"
    rf"|{_COMMONS}{_S}(?:licen[sc]\w*{_S}|cc{_S}|by{_S}|public{_S}|international{_S}|\d\W\d{_S}|«|the\W)?{_ATTR}(?P<w>(?:{_S}(?:{_NC}|{_ND}|{_SA})){{0,2}})", re.I)
_CC0 = re.compile(rf"(?:{_COMMONS}\s?\.?\s?org\s?/?\s?)?publicdomain\s?/\s?(?:zero|mark)|(?<![a-z0-9])cc[\W_]{{0,2}}(?:0(?!\W?[0-9])|zero(?![a-z]))|(?:{_COMMONS}\W{{0,3}})?public\W{{1,3}}domain\W{{1,3}}dedication", re.I)
_LABEL = re.compile(
    r"(?:(?:(?<=^)|(?<=[.‖|•·*!?»] )|(?<=[.‖|•·*!?»])|(?<=[\u3400-\u9fff] ))(?:OPEN\W{0,3}ACCESS|Open\W{0,3}Access)|(?<=\d )OPEN ACCESS)(?!\w)"
    r"(?!\s*(?:\d|,|J\b|Journals?\b|Maced|Emerg|Repositor|Thes[ie]s|Dissert|Polic|Librar|Text|Med|Educ|Initiative|Week|Movement|Option|Publishing|Author|Choice|Book|Button|Collection|Rheum|Surg|Case|Infect|"
    r"Databa|Data|Resourc|Res\b|Research|Control|Self|Tools?\b|Archiv|Agreement|Fee|Advance|Series|Govern|Model|Publications?\b|[a-z(]|:))")
_BANNER = re.compile(r"(^|‖) ?OPEN\W{0,3}ACCESS(?= ?(?:‖|$))")  # capitals alone in their own block: a badge on the page
_REPL = [
    (re.compile(r"©|\(\s?c\s?\)(?=\s*(?:\d|the|auth|copy))|&copy;|ⓒ", re.I), " copyright "),
    (re.compile(r"\bfig(?:s|ure|ures)?\b\s?\.?", re.I), " figure "),
    (re.compile(r"\bu\s?\.?\s?s\s?\.?\s?(?=government)|\bunited states (?=government)", re.I), " us "),
    (_COMMONS + r"(?:\s?\.?\s?org)?", " creativecommons "),
    (r"open[\s\-]{0,3}access(?=ed|\b|[a-z])", " openaccess "), (r"(?:acceso|acesso|accesso) (?:abierto|aberto|aperto)", " openaccess "),
    (r"public[\s\-]{0,3}domain", " publicdomain "),
    (r"licenseinformation/oapa", " xoapa "), (r"oa_license_v[12]\s?#?\s?vor-?oa", " xoapa "), (r"authorchoice", " xauthorchoice "),
    (r"open\W{0,2}government\W{0,2}licen[cs]e", " xogl "),
    (r"elsevier\s?\.?\s?com/\s?open-?\s?access/\s?user-?licen[cs]e|elsevier user licen[cs]e", " xelsevieruser "),
    (r"arxiv\.org\W{1,3}(?:perpetual|non-?exclusive)", " xarxiv "),
    (r"info\W{0,2}eu\W{0,2}repo\W{0,2}semantics\W{0,2}openaccess", " xeurepo "),
    (r"\b(?:this|there)\s?is\s?an?\b", " this is an "),
]
_REPL = [(re.compile(p, re.I) if isinstance(p, str) else p, r) for p, r in _REPL]
_EDGE = re.compile(r"[.;:|‖•·。]+(?:\s|$)|‖")


def _is_name(m):
    """'CC BY' is a licence; '4 cc by expelling' (a volume) and 'the CC by NIST' (cloud computing) aren't."""
    x, t = m.group(0), m.string
    if m.group("s") is None or m.group("s") or "BY" in x:
        return True
    return bool(re.search(r"licen|creative|copyright|©|open.?access", t[max(0, m.start() - 60):m.start()] + " " + t[m.end():m.end() + 40], re.I) or re.match(r"[\W_]{0,3}[1-4][.,]\d", t[m.end():m.end() + 8])) \
        and not re.search(r"\d\s$", t[max(0, m.start() - 2):m.start()])


def _token(m):
    if not _is_name(m):
        return " cubic "
    if m.group("w") is not None:
        w = m.group("w")
        nc, nd, sa = re.search(_NC, w, re.I), re.search(_ND, w, re.I), re.search(_SA, w, re.I)
        x = ("nc" if nc else "") + ("nd" if nd else "sa" if sa else "")
    else:
        x = re.sub(r"[\W_]", "", (m.group("u") if m.group("u") is not None else m.group("s")).lower())
        x = ("nc" if "nc" in x else "") + ("nd" if "nd" in x else "sa" if "sa" in x else "")
    return f" xccurl xccby{x} " if m.group("u") is not None else f" xccby{x} "


_SHAPED = re.compile("[\ufb50-\ufdff\ufe70-\ufefc]")  # Arabic letters stored as the shapes printed


def words(t):
    """Plain lower-case words, one space apart; '.' marks the end of a sentence or block."""
    if _SHAPED.search(t):
        t = unicodedata.normalize("NFKC", t)
    t = _CC0.sub(" xcczero ", _CC.sub(_token, _LABEL.sub(" oalabel ", _BANNER.sub(r"\1 OPEN ACCESS OABANNER ", t))))
    for p, r in _REPL:
        t = p.sub(r, t)
    t = re.sub(r"[^\w.]+", " ", _EDGE.sub(" . ", t).lower())
    return " " + re.sub(r"(?: \.)+ ", " . ", re.sub(r"\s+", " ", re.sub(r"(?<=\w)\.|\.(?=\w)", " ", t)) + " ").strip() + " "


# ---------------------------------------------------------------- 3. whose licence is it?
_THING = (r"(?:article|articles|work|works|paper|papers|publication|publications|chapter|book|ebook|journal|manuscript|document|report|review|preprint|issue|volume|title|text|"
          r"contribution|proceedings|thesis|dissertation|monograph|content|contents|material|materials|protocol|editorial|letter|abstract|poster|edition|version|study|website|deliverable|brief)")
_OWN = re.compile("|".join([
    rf" (?:this|the present|these|our|each|all|published|the) (?:\S+ ){{0,3}}{_THING} (?:\S+ ){{0,16}}$",
    r" openaccess (?:\S+ ){0,14}$", r" oalabel (?:\S+ ){0,8}$",
    r" (?:copyright|copyrights|copyleft|copyrighted) (?:\S+ ){0,22}$", r" authors? (?:\S+ ){0,16}$", r" (?:received|accepted|revised) (?:\S+ ){0,8}$",
    r" (?:licensed|licenced|distributed|published|released|available|offered|issued|shared|provided|protected|covered) (?:\S+ ){0,9}?(?:under|by|with|via|through|per|within|in|according to|subject to) (?:\S+ ){0,7}$",
    r"^ (?:licen[sc]ed? |cc )?$", r" ediciones universidad de salamanca (?:\. )?$", r" (?:nc |by )?(?:nd|sa|nc) $", r" (?:consulte|consúltese|consultar|visite|visit|see|view|ver|vea) (?:\S+ ){0,6}$",
    r" (?:n[aã]o comercial|no ?comercial|reconocimiento|sinobra\w*|n[aã]oderivativos|sinderivad\w*|atribui[cç][aã]o|atribuci[oó]n|attribution|internacional|international) (?:\S+ ){0,6}$",
    # Spanish, Portuguese, Catalan, Italian, French, Romanian
    r" (?:obras?|art[ií]culos?|artigos?|articol\w*|trabajos?|trabalhos?|textos?|revistas?|rivista|publicaci[oó]n\w*|publica[cç][aã]o|documentos?|contenidos?|conteúdos?|libros?|livros?|œuvre|oeuvre|revue|ouvrage|opera|lucrare\w*|questo|questa|cet|cette|esta|este|esse) (?:\S+ ){0,18}$",
    r" (?:bajo|sob|sota|sotto|sous|selon|distribuid\w+|publicad\w+|licenciad\w+|disponible|disponibles|dispon[ií]vel|licencia|licen[cç]a|llic[eè]ncia|licenza|licență) (?:\S+ ){0,8}$",
    # German, Dutch, Nordic
    r" (?:li[zc]en[zsc]\w*|licentie|lizenziert|veröffentlicht|dieses|dieser|diese|werk|beitrag|artikel|denna|verk|tidskrift\w*|artikkel\w*|lisens\w*|licens\w*) (?:\S+ ){0,12}$",
    # Slavic, Turkish, Indonesian, others
    r" (?:стат\w+|матери\w+|матеріал\w*|контент\w*|работ\w+|произведени\w+|твір|твор\w+|журнал\w*|публикаци\w+|публікаці\w+|видання|издани\w+|лиценз\w+|ліценз\w+|доступ\w*|условия\w*|умов\w*) (?:\S+ ){0,14}$",
    r" (?:makale\w*|eser\w*|çalışma\w*|dergi\w*|yayın\w*|lisans\w*|lisensi|karya|jurnal|naskah|dilisensikan|článek|článok|dílo|díla|licenc\w*|práce|artykuł\w*|utw[oó]r\w*|czasopism\w+|licencj\w*|članak|rad|delo|časopis\w*|ovaj|tento|niniejsz\w+|raksts|publicēt\w*|licenc\w+|djelo|objavljen\w*) (?:\S+ ){0,12}$",
    r"(?:本文|论文|論文|作品|本刊|期刊|文章|许可|許可|授權|授权|ライセンス|라이선스|라이센스|저작물|논문|المجلة|المقال|البحث|ترخيص|رخصة|مقاله|مقالات|مجوز|مجله|لیسانس|نشریه|บทความ|สัญญาอนุญาต|लाइसेंस)\S* (?:\S+ ){0,14}$",
    r" (?:giấy phép|bài báo) (?:\S+ ){0,10}$",
    r" (?:litsents\w*|rilasciat\w+|distribuit[oaie]|lavoro) (?:\S+ ){0,8}$", r" авторськ?[іи]е? права (?:захищен\w+|защищен\w+) \. $", r" has adopted the $",
    r" (?:details|terms|copy) of this (?:creativecommons )?licen[cs]e (?:\S+ ){0,6}$",
]))
_OWN_AFTER = re.compile(
    r"^ (?:\d \d )?(?:deed )?(?:\w\w )?(?:\. )?(?:regulation or exceeds the permitted use|weitere details zur lizenz) |^ (?:\S+ ){0,12}?(?:(?:which|that|and|it) (?:permits?|allows?|lets|enables|permitted)|permits? (?:unrestricted|use|non|any|copy\w*|others)|permitting|allow(?:s|ing) (?:others|third|users|anyone|readers|unrestricted|for|re)|"
    r"you are free|provided (?:that )?the original|reproduction in any medium|unrestricted use|further distribution of this work|lisansı|lisanslan\w+|açık erişim\w*|direitos para esta|derechos reservados|puede ser reproducid\w|direitos reservados) ")
# plainly this paper
_SELF = re.compile(
    rf" hisarticle| directly from the copyright holder (?:\. )?to view a copy of this licen[cs]e visit | (?:this|present|esta|este|diese\w*|questo|questa|cet|cette|bu|ovaj|tento|стаття|статья|本文|本論文) (?:is )?(?:an? )?(?:\S+ ){{0,3}}(?:{_THING}|openaccess|obra|artículo|articulo|artigo|trabajo|trabalho|texto|documento|revista|publicación|publicação|werk|beitrag|artikel|articolo|opera|œuvre|article|makale|eser|поширюється|доступна)\b")
_COPYRIGHT = re.compile(r" copyright (?:by |of )?(?:the )?(?:\d{4} )?(?:(?:by )?(?:the )?)?authors?\b| copyright (?:\S+ ){0,10}$")
_W = r"(?:(?!\. )\S+ )"  # one word, not over the end of the sentence
_NOT_OWN = re.compile("|".join([
    r" governed by the applicable $", r" (?:is|are|was|were) not (?:licen[sc]ed|distributed|published|released|available) (?:under|by|with) (?:\S+ ){0,4}$", r" opportunity to publish (?:\S+ ){0,14}$", r" identical to the $", r" marked with (?:an? )?$",
    r" (?:some|several|algumas|algunas|tipos de|types of) (?:creativecommons )?(?:licen\w+) (?:\S+ ){0,30}$", rf" (?:data|codes?) {_W}{{0,20}}deposited {_W}{{0,12}}$", r" changed to openaccess (?:\S+ ){0,4}$", r" (?:click on the link|to preview the terms) (?:\S+ ){0,24}$",
    rf" will be (?:\S+ ){{0,3}}(?:published|released|made|licen[sc]ed|distributed) {_W}{{0,8}}$", r"(?<!copyright \.) articles? published under (?:the |an? )?$", r" publish your (?:article|paper|work|research) (?:\S+ ){0,4}$", r" (?:terms of any|following|either|any|e g|such as|for example) (?:an? |the )?$",
    rf" (?:choice|selection|range|options?|choose|select|opt|offers?) {_W}{{0,9}}$",
    rf" authors? (?:can|may|who|should|must|could|wish\w*|whose|opting|choosing) {_W}{{0,18}}$",
    rf" (?:submit|submission|submitting) {_W}{{0,10}}$",
    r" your choice (?:\S+ ){0,20}$", r" (?:following|these|two|three|four) (?:\S+ ){0,6}(?:licen[sc]es|licen[sc]e terms|options) (?:\S+ ){0,10}$",
    r" agreements? oaa (?:\S+ ){0,14}$", r" license openaccess agreements? (?:\S+ ){0,14}$",
    rf" for the purposes? of openaccess {_W}{{0,22}}$",  # a funder's clause about the accepted manuscript
]))
# a credit or a source: the nearest words before the licence name, in the same sentence
_CREDIT = re.compile(
    r" (?:photo|photos|photograph\w*|fotograf\w*|foto|fotos|fotografía|image|images|imagen|imagem|imagens|imágenes|immagine|figure|maps?|mapa|karte|picture|pictures|illustration|illustrations|ilustración|video|screenshot|logo|icon|icons|drawing|painting|"
    r"credit|credits|courtesy|flickr|wikimedia|wikipedia|openstreetmap|unsplash|pixabay|adapted|reproduced|reprinted|reused|modified|redrawn|source|sources|fuente|fonte|quelle|abb|abbildung|bild|caption|"
    r"data|dados|datos|daten|corpus|corpora|lexicon|treebank|derivative|dataset|datasets|database|databases|code|software|package|tiles|genome|repository|dryad|zenodo|figshare|github|world bank|banco mundial|health organi[sz]ation|unesco|united nations|fao|unicef|oecd|museum|library fol|libraries|outils|tools|information on|geneva|genebra|ginebra|rome|undp|unep|ipcc|"
    r"servier|biorender|smart|iea|template|font|questionnaire|scale|tool|instrument|module|checklist|registration|lecture|slides|clip|framework|specification) (?:(?!\. )\S+ ){0,16}$")
# a credit that the sentence edge doesn't end: "Photo credit. Jane Doe, CC BY-SA 3.0 via Wikimedia Commons"
_CREDIT_FAR = re.compile(r" (?:(?:photo|image|picture|figure|map) (?:credits?|courtesy|source)|(?:photo|image) by|(?:reproduced|adapted|reprinted|reused|modified|redrawn|taken) (?:with (?:\S+ ){1,4})?(?:from|after)|credits? (?:photo|image)\w*|crédits? photo\w*|créditos? (?:das? |de )?(?:foto|imag)\w*|bildnachweis\w*|fotos?|bild|photo \. copyright|courtesy of|no changes? (?:has|have|was|were) (?:been )?made|copyright (?:\d{4} )?cern for the benefit|stock adobe|adobe stock|shutterstock|istock|getty images|servier medical) (?:\S+ ){0,18}$| library (?:\S+ )?fol (?:\S+ ){0,8}$| et al \d{4}\w? (?:\. )?copyright (?!resides |remains )(?:\S+ ){0,10}$| (?:source|fuente|fonte|quelle) \. (?:(?!\. )\S+ ){0,14}$| credits? \. (?:\S+ ){0,6}$")
_CREDIT_AFTER = re.compile(r"^ (?:(?!xrefopen )\S+ ){0,9}(?:wikimedia|wikipedia|flickr|unsplash|pixabay|openstreetmap|was used to|were used to|annex a|with permission from|reproduced from|adapted from|image by|photo by)\b|^ (?:\d \d )?(?:for non commercial purposes )?lets others |^ (?:\d \d )?(?:\w\w )?(?:licen[sc]e )?(?:\. )?source \. ref ")
_NOTE_AFTER = re.compile(r"^ (?:\d \d )?(?:international |unported |generic )?licen[cs]e \d{1,3} \. ")  # a numbered credit
_PRISMA = re.compile(r" n71 (?:\S+ ){0,24}$")  # the PRISMA 2020 flow diagram carries its own licence line
_CREDIT_FIG = re.compile(r" (?:adapted|reproduced|reprinted|reused|modified|redrawn|source|sources|courtesy|permission|credit|from ref|museum|library|libraries|archives?|image|images|photo|photograph|map|maps) (?:\S+ ){0,40}$")
_FOOTER = re.compile(r" (?:is|are) (?:\S+ )?(?:licen[sc]ed|published|distributed|available|made available) (?:\S+ )?under (?:an?|the) (?:\S+ ){0,3}$| submitted for (?:possible )?openaccess publication (?:\S+ ){0,8}$"
                     r"| persistent ?link (?:\S+ ){0,12}\S*licen[cs]e (?:\. )?$| (?:más|mais) informa\S+ (?:\S+ ){0,6}$| copyright (?:\S+ ){0,10}under the licen[cs]e $"
                     r"| is an? openaccess (?:article|journal) (?:distributed|published|licen[sc]ed) under (?:\S+ ){0,6}$| ediciones universidad de salamanca (?:\. )?$"
                     r"| (?:contenidos?|conteúdos?|revista|artículo|articulo|artigo|obra) (?:\S+ ){0,6}(?:publicad\w+|licenciad\w+|distribuid\w+) (?:bajo|sob) (?:\S+ ){0,4}$| (?:lizenz|licencia|licença|licenza) \. $| copyright (?:c )?\d{4} (?:\. )?(?:by )?(?:the )?(?:respective )?authors? (?:cc )?(?:\. )?(?:licen[sc]ed under )?$"
                     r"| (?:aprovado|aceito|aceptado|accepted) (?:em |el )?(?:\S*\d\S* ){1,4}(?:licença |licencia |licen[sc]e )?$| raksts publicēts (?:\S+ ){0,8}$"
                     r"| copyright \d{4} (?:by )?(?:\S+ ){1,6}is licen[sc]ed under (?:an? |the )?$| obra está (?:bajo|protegida por) una licencia $| ovo djelo (?:\S+ ){1,4}licenc\w+ $| užití tohoto díla (?:\S+ ){1,5}$")
_CITED_FIG = re.compile(r" et al (?:(?!xfigopen )\S+ ){0,16}$| (?:wiley sons|springer nature|elsevier|wiley vch verlag\S*|mdpi|frontiers) (?:\. )?(?:licen[sc]ed under (?:an? |the )?)?$")  # "Source: Duchi et al. [301], John Wiley & Sons, CC BY 4.0"
_LIST = re.compile(r" (?:\d{4}\w?|\d{5,7}|ref \S+|iop publishing|elsevier|springer|wiley) (?:\. )?(?:licen[sc]ed|published|printed|reused|used) under (?:an? |the )?$| by (?:(?!the )\S+ ){1,3}is licen[sc]ed under (?:an? |the )?$"
                   r"| (?:\S*\d\S* ){3}(?:\. )?licen[sc]ed under (?:an? |the )?$| doi (?:\S+ ){1,9}licen[sc]ed under (?:an? |the )?$")  # "Appl. Phys. 3, 092408 (2018), licensed under"
_HOSTED = re.compile(r" (?:github (?:com|io)|huggingface co|osf io|kaggle com|gitlab com|openaccess policy and practice by) (?!kermitt2 )(?:\S+ ){0,24}$")
_DATED = re.compile(r" (?:published|accepted|received|copyright|online) (?:\. )?(?:\d{1,2} )?(?:[a-z]+ )?(?:\d{1,2} )?\d{4} (?:\. )?(?:licen[sc]ed|published) under (?:an? |the )?$")
_IF = re.compile(rf" (?:if|unless|when|where) {_W}{{0,14}}$")
_ISSUE = re.compile(r" (?:issn|vol|v|volume|no|n|nr|issue|doi|jilid|том|№) (?:\. )?(?:\S+ ){0,12}$")
_MASTHEAD = re.compile(r" (?:e ?)?issn (?:\S+ ){0,14}$| \d{4} \d{3}[\dx] (?:\. )?(?:(?:print|on ?line|e|p|on line) (?:\. )?){1,2}(?:\d{4} \d{3}[\dx] (?:\. )?(?:print|on line|online)? ?(?:\. )?)?$")
_FIRST = re.compile(r" github com kermitt2 grobid \. $")  # the licence is the first thing on the first page
_WITHIN = re.compile(r" (?:the|an?|by|under|of|and|or|with|via|from|license|licence|licensed|is|are|as|xccurl|xccby\w*|creativecommons|\d+|et al|copyright) $")
_TERMS_AFTER = re.compile(r"^ (?:\S+ ){0,24}(?:(?:free|wish|able) to choose|(?:may|can|must) choose|if you (?:select|choose|wish)|option is selected|to preview the terms|authors do not need permission) ")
_TOPIC = re.compile(r"^ (?:licen[cs]es? )?(?:and \S+ )?(?:are|is|were|was) (?:also )?(?:discussed|explained|described|considered|used (?:by|to)|one of) ")
_BARE = re.compile(r" (?:https? )?xccurl $")
_CITED = re.compile(r" (?:et al|doi|pp|vol|accessed|retrieved|isbn|dostupno|acesso|available) (?:\S+ ){0,9}$")
_ALONE = re.compile(r"^ (?:\d \d )?(?:international |unported )?(?:licen[sc]e )?\. ")
_IGO_AFTER = re.compile(r"^ (?:\d\S* ){0,2}\d*igo\b(?! legalcode)")
_AAM = re.compile(r"^ (?:\S+ ){0,12}(?:author s? ?)?accepted (?:manuscript|version)|^ (?:\S+ ){0,8}to any author ")
_MANUSCRIPT = re.compile(r" manuscript version (?:\S+ ){0,10}$")


def _inside(w, at, what):
    """Is this word inside a reference entry (xref) or a figure (xfig)?"""
    o, c = w.rfind(f" {what}open ", 0, at), w.rfind(f" {what}close ", 0, at)
    if o >= 0 or c >= 0:
        return o > c
    o, c = w.find(f" {what}open ", at), w.find(f" {what}close ", at)
    return c >= 0 and (o < 0 or c < o)


def _dois(doi):
    """(" registrant ", " whole doi "), in the words the text uses, or None."""
    if not doi or "/" not in doi:
        return None
    pre, suf = doi.lower().split("/", 1)
    pre, suf = (" ".join(re.sub(r"[\W_]+", " ", x).split()) for x in (pre, suf))
    return f" {pre} ", f" {pre} {suf} "


def _doi_near(w, start, end, doi):
    """'own' when this paper's DOI is printed beside the statement, 'other' when a sister paper's is (letters that share a page), else None."""
    if not doi:
        return None
    left, right = (x.replace("_", " ") for x in (w[max(0, start - 230):start + 1], w[max(0, end - 1):end + 290]))
    if doi[1] in left[-140:] or doi[1] in right[:100]:
        return "own"
    if doi[1] in left or doi[1] in right:
        return None
    for side in (left[-130:], right[:210]):
        at = side.find(doi[0])
        if at >= 0:  # a sister paper's DOI has the same shape: 10.1093/eurpub/cku189 beside 10.1093/eurpub/cku188
            it = side[at:at + len(doi[1])]
            return "other" if re.sub(r"\d", "0", it) == re.sub(r"\d", "0", doi[1]) else None
    return None


# publishers that print short letters two or more to a page, each with its own DOI and licence line
_SHARED_PAGES = {" 10 1016 ", " 10 1093 ", " 10 1002 ", " 10 1111 ", " 10 1086 "}


def _neighbour(w, start, end, doi):
    """Is this the statement of the letter printed above or below this one?"""
    return bool(doi) and doi[0] in _SHARED_PAGES and _doi_near(w, start, end, doi) == "other"


def _whose(w, start, end, doi=None):
    """2 = plainly this paper's licence, 1 = reads like it, 0.5 = a licence name with nothing around it, 0 = somebody else's, general terms, or unclear."""
    left, right = w[max(0, start - 230):start + 1], w[end:end + 230]
    if _NOT_OWN.search(left) or _TERMS_AFTER.search(right) or _AAM.search(right) or _TOPIC.search(right):
        return 0
    if _CREDIT_FAR.search(left) or _CREDIT_AFTER.search(right):
        return 0
    if doi and doi[0] != " 10 3390 " and " licensee mdpi " in left:
        return 0  # another publisher's DOI with an MDPI notice: the wrong file, or a reprint
    this, after = _SELF.search(left), _OWN_AFTER.search(right)
    if _NOTE_AFTER.search(right) and not this:
        return 0
    if _neighbour(w, start, end, doi):
        return 0
    if _doi_near(w, start, end, doi) == "own" and not _CREDIT.search(left):
        return 2 if this or after else 1
    if _PRISMA.search(left):
        return 0
    if not this and not after:  # page footers do land in references and figures, so what they say decides
        if _inside(w, start, "xref") and not _FOOTER.search(left):
            return 0
        if _inside(w, start, "xfig") and (_CREDIT_FIG.search(left) or _CITED_FIG.search(left) or _LIST.search(left)):
            return 0
    if _FIRST.search(left):
        return 1
    here = this or _COPYRIGHT.search(left)
    if not here and not after and _HOSTED.search(left):
        return 0
    bare = _BARE.sub(" ", left)
    if bare == left and not here and (_IF.search(left) or _LIST.search(left) and not _DATED.search(left)):
        return 0
    if not _OWN.search(left) and not after:
        # a Creative Commons address or name standing alone is the paper's badge; in a citation or a credit it isn't
        alone = bare != left or (left.endswith(" . ") or left.endswith(" .")) and (_ALONE.search(right) or " xccurl " in w[start:end])
        masthead = _MASTHEAD.search(left) and not _inside(w, start, "xref")
        return (1 if bare != left or " xccurl " in w[start:end] or masthead else 0.5) if (alone or masthead) and not _CREDIT.search(bare) and (masthead or not _CITED.search(bare)) else 0
    if _CREDIT.search(left) and not here:
        return 0
    if _IGO_AFTER.search(right) and not here and not after:
        return 0
    return 2 if here or after else 1


# ---------------------------------------------------------------- 4. public domain; open access with no licence named
_PD = re.compile("|".join([
    r" us government (?:work|works|publication|document) (?:\S+ ){0,14}publicdomain ",
    r" an? works? of the (?:us|united states) (?:\S+ )?(?:government )?(?:\S+ ){0,14}publicdomain ",
    rf"(?<! in)(?<! of)(?<! by)(?<! within)(?<! under)(?<! for)(?<! from) (?:this|the present) (?:\S+ ){{0,2}}{_THING} (?:is|lies|falls|has been placed|was placed|has been dedicated) (?:(?!not |publici|widely |freely |available |within |neither |based |intended |to |posted )\S+ ){{0,6}}?publicdomain (?!in the united states because|because )",
    rf" (?:contents?|materials?|information|articles?) (?:\S+ ){{0,3}}(?:of|in) this {_THING} (?:is|are) (?:(?!not )\S+ ){{0,3}}?publicdomain ",
    r" all materials? (?:appearing |published |contained )?in (?:\S+ ){1,9}(?:is|are) in the publicdomain ", r" (?:government|federal) employees? (?:\S+ ){0,14}(?:is|are) in the publicdomain ",
    r" free of all copyright ", rf" (?:this|the present) {_THING} was (?:written|prepared|authored) (?:\S+ ){{0,14}}publicdomain ",
    rf"(?<! in)(?<! of)(?<! by)(?<! within)(?<! under)(?<! for)(?<! from) (?:this|the present) (?:\S+ ){{0,2}}{_THING} {_W}{{0,14}}xcczero ", r" openaccess (?:\S+ ){0,14}xcczero ", rf" xcczero {_W}{{0,10}}(?:this|the) (?:article|paper|work) ", r" this information product (?:\S+ ){0,8}publicdomain ",
]))
_PD_NOT = re.compile(r" (?:some|most|much|part) of (?:this|the) | this protocol | (?:data|dataset|datasets|metadata|code|images?|photos?|photographs?|maps?|software|sequences?|not|information(?! product)|texts?) (?:\S+ ){0,12}(?:publicdomain|xcczero) $")
_PD_TERMS = re.compile(r" (?:is|are) (?:called|considered|defined as|known as) (?:an? )?(?:\. )?(?:us government|works? of the)| (?:if|unless|when|whether|where|such as) (?:\S+ ){0,9}$")
_WAIVER = re.compile(r"^ (?:\S+ ){0,8}(?:waiver|applies|apply) (?:\S+ ){0,6}data ")
_OA = [(k, re.compile("|".join(v))) for k, v in [
    ("statement", [
        r" this is an (?:(?!subscription |hybrid )\S+ ){0,4}openaccess (?:\S+ )?(?:" + _THING[3:-1] + r"|distributed|under|case)\b", rf" this (?:\S+ ){{0,3}}{_THING} (?:is|was|has been|will be|appears) (?:(?!\. |not |hybrid |subscription |offers |option |to |on |about |neither )\S+ ){{0,6}}openaccess ",
        r" journal is (?:now |also |fully |completely |an? )*openaccess (?:\. |and |since )", r" (?:il presente|questo|questa) (?:volume|articolo|libro|opera|saggio) (?:\S+ ){0,4}openaccess ", r" openaccess policy \. all issues of ",
        r" immediately available upon publication as openaccess ", r" (?:openaccess|oalabel) article (?:\. )?published on ", r" brought to you (?:for free )?(?:and |by )?openaccess by ",
        r" oalib 1\d+ \d{1,3} openaccess library journal ", r" published under an openaccess model ", r" openaccess under the elsevier oa licen[cs]e ", r" \. an openaccess paper ", r" openaccess (?:edition|version) of this (?:work|book|publication|volume) ", r" [a-z]{3,6} an openaccess (?:\. |volume )", r" openaccess article (?:which|that) permit\w* ", r" (?:dies ist|(?:dieses|dieser|diese) (?:artikel|beitrag|buch|werk|publikation|text|band|zeitschrift|veröffentlichung|arbeit)) (?:\S+ ){0,3}openaccess ", r" (?:este|esta) (?:\S+ ){0,3}(?:artículo|articulo|artigo|revista|obra|publicación|publicação|texto|libro|livro) (?:\S+ ){0,5}openaccess ",
        r" (?:freely|available) (?:\S+ ){0,9}openaccess option\b",
        r" published (?:\S+ ){0,2}(?:with|as|by|under|in|through|via)? ?(?:an? |gold |full |immediate )?openaccess (?:at|by|under|on|article|paper|with) ", r" openaccess (?:at )?springerlink "]),
    ("funding", [
        r" openaccess (?:funding|publication|publishing|fee|fees|charge|charges) (?:(?!should |must |may |can |will |could )\S+ ){0,4}(?:enabled|provided|organi[sz]ed|supported|funded|facilitated|financed|paid|covered|sponsored) ",
        r" (?:funding|funded|paid|enabled|supported|funds) (?:\S+ ){0,3}(?:for )?openaccess (?:was |is |by |publication )(?:\S+ ){0,2}(?:provided|enabled|by|from|through) ",
        r" funding to pay the openaccess publication charges ", r" openaccess (?:was|is|has been) (?:\S+ ){0,2}(?:financed|funded|supported|sponsored|paid|made possible) ", r" waived the openaccess (?:publishing|publication|processing) fee ", r" (?:support|supported|funding|funded|acknowledge\w*) (?:\S+ ){0,6}openaccess publication funds? ", r" (?:provided|covered|covering|paid) (?:for )?(?:the )?openaccess (?:fee|fees|charge|charges) ", r" fund\w* for openaccess (?:charge|charges|publication|fee|fees|publishing)\b"]),
    ("journal-head", [
        r" (?:reviewed|refereed|international|scholarly|monthly|quarterly|index|indexed|biannual|bimonthly) (?:and )?(?:openaccess|oalabel) (?:and )?(?:peer|fully|refereed|international|double|online|monthly|journal|scholarly|multidisciplinary|quarterly|indexed|scientific|research) ",
        r" (?:openaccess|oalabel(?: \.)?) (?:and )?(?:peer|fully refereed|refereed|double blind|international journal|international peer|e journal|multidisciplinary|multi disciplinary|bimonthly|monthly|quarterly) (?!reviewed chapter|use )",
        r" issn (?:\S+ ){0,9}(?:an? )?openaccess journals? "]),
    ("journal", [
        # the journal's masthead or footer: "J Pet Environ Biotechnol, an open access journal. ISSN: 2157-7463"; in a sentence, only "this journal" or "it"
        r"(?<! in)(?<! of)(?<! is)(?<! as)(?<! with)(?<! by)(?<! from)(?<! for)(?<! on)(?<! launched)(?<! having) (?:an?|the) openaccess (?:(?!fee |charge |option |policy |but |and the )\S+ ){0,3}journal(?:vol\w*|(?= (?:\. |\d|issn |volume |vol |citation |splissue|for the basic |customer |molecular )))",
        r" openaccess journal citation ",
        r" (?:this journal|the journal|our journal|it) is an? (?:(?!not )\S+ ){0,4}openaccess (?:\S+ ){0,3}journal ", r" openaccess at https? (?:\S+ ){1,6}vol ",
        r" revista (?:\S+ ){0,6}(?:es|é) (?:una? revista |uma revista )?(?:de |em |en )?openaccess "]),
    ("stamp", [r" (?:acs xauthorchoice|xauthorchoice (?:licen[sc]e|terms|article)) ", r" x(?:oapa|arxiv|eurepo) ", r" openaccess https? (?:www nomos|scidoc org) ", r" \d{4} \d{3}[\dx] (?:\. )?(?:openaccess|oalabel) (?:\. |https? |doi )", r" \. openaccess distribution \. "]),
    ("running-head", [r" openaccess (?!journal |government |\d)(?:(?!\. )\S+ ){1,12}doi (?:\. )?(?:https )?(?:doi org )?10 \d{4}", r" (?:research|review|original|short|case) (?:article|paper|report|communication) openaccess "]),
    ("label-type", [
        r" (?:research|review|original|short|case) (?:article|paper|report|communication) (?:\. )?(?:(?!\. )\S+ ){0,5}(?:\. )?oalabel ", r" oalabel (?:\. )?(?:original |full length |peer reviewed |mini )?(?:research|review|original|short|case|technical) (?:research )?(?:article|paper|report|communication|note) "]),
    ("banner", [r" oalabel oabanner (?!. openaccess )"]),
    ("label", [r" oalabel "]),
]]
_OA_NOT = re.compile(
    r" (?:hal|archives?|repositor\w+|multi disciplinary|multidisciplinary|directory|bioone|aggregator|taverne|policy|policies|option|options|accepts|submit|choose|pure|wiley s|other|another|movement|initiative|database|databases|software|dataset|datasets|data|if|require\w*|mandate\w*|such as|in) " + _W + "{0,5}$")
_OA_NOT_AFTER = re.compile(r"^ (?:\. )?(?:(?:\S+ ){1,9}accepts articles|this (?:journal|publication) (?:offers|is a hybrid)|papers ?in consideration|archives?|repositor\w+|titles in the biological|publication please|articles? (?:are|can|may|will)|journals|theses|database|data|policy|policies|movement|option|options|model|resources?|medical education|articles? governed)\b")


# an "Open Access" heading is often just a heading; a label sits on every page, or beside the DOI or Chinese text
_LABEL_NEAR = re.compile(r"[\u3400-\u9fff]| oalabel (?:\S+ ){0,12}doi ")
_OTHER_JOURNAL = re.compile(r" (?:sister|companion) (?:\S+ ){0,16}$| (?:we publish|first of|editors? of|editor in chief of|high impact factor journal over) (?:\S+ ){0,14}$| other \S+ publications (?:\S+ ){0,6}$")
_STATEMENT_NOT = re.compile(r"^ (?:archives?|repositor\w+|databases?|data|datasets?|policy|policies|movement|resources?|self archiving|tools?|software)\b")
_NOT_THIS = re.compile(r" (?:data|dataset|datasets|code|codes|software) (?:\S+ ){0,3}(?:for|in|of|from|with|to) this | free of charge $| the next (?:\S+ ){0,25}$| over $")


def _public_domain(w, doi=None):
    for m in _PD.finditer(w):
        if _doi_near(w, m.start(), m.end(), doi) == "other":
            continue
        if (_inside(w, m.start() + 1, "xref") or _inside(w, m.start() + 1, "xfig")) and not re.search(r" this (?:article|paper|report|work) (?:is|was|has) | all material published in ", w[max(0, m.start() - 60):m.end()]):
            continue
        if not _PD_NOT.search(w[max(0, m.start() - 60):m.end()]) and not _PD_TERMS.search(w[max(0, m.start() - 70):m.end()]) and not _PD_TERMS.search(w[max(0, m.start() - 70):m.start() + 1]) and not _WAIVER.search(w[m.end() - 1:m.end() + 160]):
            return True
    return False


def _open_access(w, doi=None):
    """The kind of open-access statement the text makes about itself, or None."""
    if not doi:  # a repository's own cover line ("brought to you for free and open access by Digital Commons") says nothing about the paper
        w = w.replace(" free and openaccess ", " free and open ")
    for kind, rx in _OA:
        for m in rx.finditer(w):
            hit = m.group(0)
            k = max(hit.rfind(" openaccess "), hit.rfind(" oalabel "))
            if kind not in ("statement", "running-head", "journal-head") and _inside(w, m.start() + 1, "xref"):
                continue
            if k < 0:
                return kind
            at = m.start() + k
            end = at + (11 if hit[k:].startswith(" openaccess ") else 8)
            if kind == "statement":
                if doi and doi[0] != " 10 3390 " and " licensee mdpi " in w[max(0, at - 230):at + 1]:
                    continue
                if _neighbour(w, at, end, doi) or _STATEMENT_NOT.search(w[end:end + 60]) or _NOT_THIS.search(w[max(0, m.start() - 70):at + 1]):
                    continue
                return kind
            if kind in ("journal", "journal-head") and _OTHER_JOURNAL.search(w[max(0, at - 130):at + 1]):
                continue
            if kind == "label" and not (w.count(" oalabel ") > 2 or _LABEL_NEAR.search(w[max(0, at - 50):end + 50])):
                continue
            if (hit[k:].startswith(" oalabel ") or not _OA_NOT.search(w[max(0, at - 70):at + 1])) and not _OA_NOT_AFTER.search(w[end:end + 90]):
                return kind
    return None


_NAMES = {"": "cc-by", "nc": "cc-by-nc", "nd": "cc-by-nd", "sa": "cc-by-sa", "ncnd": "cc-by-nc-nd", "ncsa": "cc-by-nc-sa"}
_TOKEN = re.compile(r" xccby(nc)?(nd|sa)?(?= )")


_LONG = 200_000  # characters of TEI: a thesis, a book, a whole issue


def read_license(texts, doi=None, length=0):
    """The licence the paper states for itself, from the cleaned text around its licence words; None when it states none."""
    return explain(texts, doi, length)[0]


def explain(texts, doi=None, length=0):
    """(licence, the kind of statement it rests on). `doi` is None for a repository's copy."""
    if not doi and length >= _LONG:
        return None, None  # a thesis reprints articles with their licence lines: of 44 judged, 9 of these were the thesis's own
    W, doi = [words(t) for t in texts], _dois(doi)
    if any(" xelsevieruser " in w for w in W):
        return None, "elsevier-user"  # Elsevier's open archive: free to read, not an open licence
    found, feet = [], {}
    for w in W:
        ms = [(m.start(), m.end(), m.group(1) or "", m.group(2) or "") for m in _TOKEN.finditer(w)]
        i = 0
        while i < len(ms):  # names close together are one statement: "Creative Commons Attribution License (CC BY-NC 4.0)"
            j = i
            while j + 1 < len(ms) and ms[j + 1][0] - ms[j][1] < 60 and " this " not in w[ms[j][1]:ms[j + 1][0]]:
                j += 1
            k = _whose(w, ms[i][0], ms[j][1], doi)
            if " or " in "".join(w[a[1]:b[0] + 1] for a, b in zip(ms[i:j], ms[i + 1:j + 1])):
                k = 0  # "marked with a CC BY or CC BY-NC-ND licence": a journal's terms
            group = ms[i:j + 1]
            if len({g[2:] for g in group}) > 2:
                k = 0  # "this journal uses the CC BY, CC BY-NC and CC BY-NC-ND licences"
            nc = "nc" if any(g[2] for g in group) else ""
            nd = "nd" if any(g[3] == "nd" for g in group) else "sa" if any(g[3] == "sa" for g in group) else ""
            name = _NAMES[nc + nd]
            own = [_NAMES[g[2] + g[3]] for g in group]
            if name not in own:
                name = own[0]
            if k:
                found.append((k, name))
            if k < 1 and not _inside(w, ms[i][0], "xref"):
                left = w[max(0, ms[i][0] - 120):ms[i][0] + 1]
                if _ISSUE.search(left) and not _CREDIT_FIG.search(left):
                    near = re.sub(r"\d+", "0", w[max(0, ms[i][0] - 260):ms[i][0] + 1]).split()
                    pages = feet.setdefault((" ".join(near[-6:]), name), set())
                    pages.add(" ".join(near[1:4]))  # the page's own text before the footer differs from page to page
                    if len(pages) == 3:
                        found.append((1, name))  # a page footer: "Journal, v. 9, n. 9, 2020 (CC BY 4.0) | ISSN 2525-3409"
                if i == j and re.match(r" [1-4] 0 ", w[ms[j][1]:]) and not _WITHIN.search(left) and not any(x.search(left) for x in (_CREDIT, _CITED_FIG, _LIST)) and not _inside(w, ms[i][0], "xfig"):
                    pages = feet.setdefault(name, set())
                    pages.add(" ".join(left.split()[-4:]))
                    if len(pages) == 4:
                        found.append((1, name))  # a badge that lands in the middle of sentences, page after page
            i = j + 1
    sure = [f for f in found if f[0] >= 1]
    if not sure and len(found) >= 3 and len({n for _, n in found}) == 1:
        sure = found  # the same bare name again and again: the page footer
    if sure:
        found, top = sure, max(k for k, _ in sure)
        names = [n for k, n in found if k == top]
        if top == 1 and len(set(names)) > 2:
            return None, None  # a list of credits: CC BY-NC, CC BY-SA, CC BY
        return max(sorted(set(names)), key=lambda n: (names.count(n), len(n))), "cc-own" if top == 2 else "cc-likely"
    if any(_public_domain(w, doi) for w in W):
        return "public-domain", "public-domain"
    kinds = {_open_access(w, doi) for w in W} - {None}
    if kinds:
        return "other-oa", min(kinds, key=[k for k, _ in _OA].index)
    for w in W:
        for m in re.finditer(" xogl ", w):
            if _whose(w, m.start(), m.end() - 1, doi) == 2 or " except where otherwise stated it is licensed " in w[max(0, m.start() - 160):m.start()]:
                return "other-oa", "uk-ogl"
    return None, None


def pdf_license(xml, doi=None):
    return read_license([clean(s) for s in segments(xml)], doi, len(xml)) if xml else None
