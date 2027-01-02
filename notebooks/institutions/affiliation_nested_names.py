"""Nested-name rule for the affiliation matcher (oxjob #2595). A plain module, not a notebook: AffiliationMatcherNightly
imports it after the chooser and #1803's one_namesake. Tests: `python -m pytest notebooks/institutions/tests` from the
repo root.
"""
import re

from utils.affiliation_matcher.nightly import _folded
from utils.affiliation_matcher.retrieve import fold

# Two different institutions whose names nest: the inner one's name is a piece of the outer one's (oxjob #2595).
# "Shahid Beheshti University of Medical Sciences" holds "Shahid Beheshti University", a different university; the
# chooser keeps both on such strings, and new ones come every night. When both are chosen, the inner one is dropped if
# the string names the outer one (`outer`) and, once every such name is cut out, names the inner one nowhere else
# (`inner`). A string that names the outer one by no listed name, or names the inner one on its own too, keeps both,
# which is the answer before this rule; so an `outer` list errs toward fewer names and an `inner` list toward more.
# Each pair was read on hand-checked strings first (neither id is the other's parent or ROR relation); add a pair the
# same way, never by rule. Patterns run on the folded copy only (accents dropped, lower case, punctuation to single
# spaces: "Universidad Pública de Navarra (UPNA)" -> "universidad publica de navarra upna ").
_U = r"univ(?:ersity|ersidad|ersidade|ersite|ersita|ersitat|ersitaet)?"
_MS = r"(?:univ(?:ersity)?\s(?:of\s)?med(?:ical|icine)?\s(?:sci\w*|serv\w*)|med(?:ical)?\s(?:sci\w*\s)?univ(?:ersity)?)"


def _iran_med(city):
    """An Iranian city's university and its separate university of medical sciences."""
    return rf"\b{city}\s{_MS}", rf"\b{city}\s{_U}\b|\b{_U}\s(?:of\s)?{city}\b"


_URMIA = r"(?:urmia|orumieh|urumieh|uromieh|orumiyeh|urmiyeh)"
_MN = r"minn?e\s?ss?ott?a"  # Minnesota, its typos and a line-break split ("Minne- sota" folds to "minne sota")
_SUM = r"(?:sumatera|sumatra|suamatera|sumtra|sumetera)"  # Sumatra and the typos UINSU's strings print
_NEG = r"(?:negeri|negri|negeru|negei)"  # Negeri ("state") and its typos
NESTED_PAIRS = [
    # (inner id, outer id, outer's names, inner's names: regex sources), inner < outer
    # Shahid Beheshti University I48379061 < Shahid Beheshti University of Medical Sciences I58048189 (Tehran)
    (48379061, 58048189,
     (rf"(?:shahid\s|shaheed\s)?beheshti\s(?:{_MS}|univ(?:ersity)?\s(?:m\sc|mc)\b)|\bsbmu\b|\bsbums\b|علوم\sپزشکی\s(?:و\sخدمات\sبهداشتی\sدرمانی\s)?شهید\sبهشتی"),
     (rf"beheshti\s{_U}\b|\b{_U}\s(?:of\s)?(?:shahid\s)?beheshti\b|\bsbu\b|دانشگاه\sشهید\sبهشتی")),
    # Hamamatsu University I13491362 (private, Hamamatsu) < Hamamatsu University School of Medicine I3123035732, whose
    # hospital is Hamamatsu University Hospital
    (13491362, 3123035732,
     (r"hamamatsu\s(?:univ(?:ersity)?\s(?:(?:school|sch)\s(?:of\s)?med\w*|hosp\w*|(?:of\s)?med(?:ical)?\s(?:sci\w*|school))"
                r"|med(?:ical)?\suniv(?:ersity)?|ika\sdaigaku)|浜松医科大学|\bhama\smed\b"),
     (r"hamamatsu\suniv(?:ersity)?\b|university\sof\shamamatsu|浜松大学")),
    # Shiraz University I166459259 < Shiraz University of Medical Sciences I194604659
    (166459259, 194604659,
     (rf"\bshiraz\s{_MS}|\bsums\b|علوم\sپزشکی\sشیراز"),
     (rf"\bshiraz\s{_U}\b|\b{_U}\s(?:of\s)?shiraz\b|\bshirazu\b|دانشگاه\sشیراز")),
    # Texas Tech University I12315562 < Texas Tech University Health Sciences Center I926076166 (separate since 1979)
    (12315562, 926076166,
     (r"texas\stech\s(?:univ(?:ersity)?\s)?(?:health|hlth)\ssci\w*(?:\s(?:center|centre|ctr|cent))?|\bttuhsc\b|\bttu\shsc\b"),
     (r"texas\stech\suniv(?:ersity)?\b|\bttu\b(?!\shsc)")),
    # Tunis University (Université de Tunis) I108714496 < Tunis El Manar University I63596082
    (108714496, 63596082,
     (rf"(?:\b{_U}\s(?:of\s|de\s)?)?tunis\s(?:el\s?|al\s)?manar(?:\s(?:tunis\s)?{_U}\b)?|\bel\s?manar\s(?:tunis\s)?{_U}\b|\butm\srnu\b|جامعة\sتونس\sالمنار"),
     (rf"\b{_U}\s(?:of\s|de\s)?tunis\b|\btunis\s{_U}\b|\butunis\b|جامعة\sتونس")),
    # Urmia University I38476204 < Urmia University of Medical Sciences I4391767979
    (38476204, 4391767979, *_iran_med(_URMIA)),
    # Lorestan University I3123046734 < Lorestan University of Medical Sciences I3121602497
    (3123046734, 3121602497, *_iran_med("lorestan")),
    # Shahrekord University I127908078 < Shahrekord University of Medical Sciences I170350485
    (127908078, 170350485, *_iran_med(r"shahr[e]?\s?kord")),
    # China University of Geosciences (Wuhan) I3124059619 < China University of Geosciences (Beijing) I3125743391
    (3124059619, 3125743391,
     (r"china\suniv(?:ersity)?\s(?:of\s)?geosci\w*\s(?:beijing|peking)\b|\bcugb\b|中国地质大学\s?北京"),
     (r"china\suniv(?:ersity)?\s(?:of\s)?geosci\w*|\bcug\b|中国地质大学")),
    # Università della Svizzera italiana I57201433 < SUPSI I15196421 (Scuola universitaria professionale della Svizzera
    # italiana); IDSIA, their joint institute, keeps both
    (57201433, 15196421,
     (r"scuola\suniversitaria\sprofessionale\sdella\ssvizzera\sitaliana|\bsupsi\b|haute\secole\sspecialisee\sde\sla\ssuisse\sitalienne"
                r"|univ(?:ersity)?\sof\sapplied\ssci\w*\s(?:and\sarts\s)?(?:of\s)?(?:southern|italian)\sswitzerland|fachhochschule\ssudschweiz"),
     (rf"\b(?:u|{_U})\sdella\ssvizzera\sitaliana|universite\sde\sla\ssuisse\sitalienne|\busi\b|\b{_U}\s(?:of\s|di\s)?lugano\b"
                r"|univ(?:ersity)?\sof\s(?:southern|italian)\sswitzerland|\bidsia\b|dalle\smolle")),
    # Universidad de Navarra (UNAV, Pamplona) I88155538 < Universidad Pública de Navarra (UPNA) I175051016. unavarra.es
    # is UPNA's domain, unav.es / unav.edu UNAV's.
    (88155538, 175051016,
     (rf"\b{_U}\s(?:publica|public|publ)\s(?:de\s|of\s)?navarr[ae]\b|\bpublic\suniv(?:ersity)?\s(?:of\s)?navarr[ae]\b"
                r"|\bnavarr[ae]\spublic\suniv(?:ersity)?\b|nafarroako\sunibertsitate\spublikoa|\bupna\b|\bunavarra\b"),
     (rf"\b{_U}\s(?:de\s|of\s)?navarr[ae]\b|\bnavarr[ae]\suniv(?:ersity)?\b(?!\shosp)|\bunav\b|clinica\suniv\w*\s(?:de\s)?navarr[ae]"
                r"|university\sclinic\sof\snavarr[ae]")),
    # Hochschule Hannover (HsH, applied sciences) I140025399 < Tierärztliche Hochschule Hannover (TiHo) I189991 and
    # < Medizinische Hochschule Hannover (MHH) I34809795
    (140025399, 189991,
     (r"tier(?:a|ae)rztlich\w*\shochschule(?:\shann?over)?|\btiho\b|stiftung\stier\w*\shochschule"
                r"|univ(?:ersity)?\s(?:of\s)?vet\w*\s(?:med\w*\s)?(?:foundation\s)?hann?over|hann?over\svet\w*\s(?:school|univ\w*)"),
     (r"hochschule\shann?over|\bhs\shann?over\b|univ(?:ersity)?\sof\sapplied\ssci\w*\s(?:and\sarts\s)?(?:of\s)?hann?over"
                r"|hann?over\suniv(?:ersity)?\sof\sapplied\ssci\w*|\bhsh\b")),
    (140025399, 34809795,
     (r"medizinisch\w*\shochschule(?:\shann?over)?|hann?over\smed\w*\sschool|med\w*\sschool\s(?:of\s)?hann?over|\bmhh\b"),
     (r"hochschule\shann?over|\bhs\shann?over\b|univ(?:ersity)?\sof\sapplied\ssci\w*\s(?:and\sarts\s)?(?:of\s)?hann?over"
                r"|hann?over\suniv(?:ersity)?\sof\sapplied\ssci\w*|\bhsh\b")),
    # National University of Singapore I165932596 < University of Malaya I33849332 (Kuala Lumpur) (oxjob #3013, ZD
    # 29244). The names don't nest; they coincide: ROR lists "University of Malaya" as an alias of NUS (its name until
    # 1962, when the Singapore division split from the Kuala Lumpur one, which kept the name), so the chooser keeps NUS
    # beside UM on strings that name only the Malaysian university ("Department of Decision Science, Faculty of Business
    # and Economics, University of Malaya, Malaysia"). NUS goes when, with UM's names cut out, nothing names Singapore or
    # one of NUS's own names, schools or predecessors ("University of Malaya, Singapore" and "Raffles Professor of
    # Zoology in the University of Malaya, 1950-60" keep both). No ROR relationship between the two.
    (165932596, 33849332,
     (r"\b(?:u|uni|univ\w*|unvi\w*)\s(?:of\s|de\s)?malaya\b|\bmalaya\suniv\w*|马来亚大学"),
     (r"singapore|singapura|\bnus\b|kent\sridge|bukit\stimah|yong\sloo\slin|lee\skuan\syew|king\sedward\svii"
                r"|raffles|\bedu\ssg\b|新加坡")),
    # St. Thomas University I4210167006 (Amagasaki, Japan; closed, ROR 022mc7478 inactive) < Sapientia Hungarian
    # University of Transylvania I43886 (Cluj-Napoca, Targu Mures, Miercurea Ciuc) (oxjob #3936, ZD 30932). The names
    # don't nest; they coincide: ROR lists "Sapientia University" (with "Eichi University", its old name) as an alias of
    # St. Thomas, so the chooser keeps St. Thomas beside the Romanian university on strings that name only it ("Faculty
    # of Technical and Human Science, Sapientia University, Tirgu-Mures"). St. Thomas goes when, with "Sapientia" cut
    # out, nothing names Japan or one of St. Thomas's own names or places ("Laboratory of Health Science, Sapientia
    # University, Amagasaki, Hyogo" and "Sapientia University, Osaka" keep both). No ROR relationship between the two.
    # Strings the chooser gives St. Thomas alone are not this rule's (it only drops); RAS curations fixed those.
    (4210167006, 43886,
     (r"\bsapientia\b"),
     (r"japan|nippon|\bjpn\b|amagasaki|hyogo|osaka|nakoji|\beichi\b|\bst\s?thomas\b|\bsaint\sthomas\b"
                r"|日本|尼崎|兵庫|大阪|英知|トマス|トーマス|토마스|일본")),
    # University of Minnesota System I2800403580 < University of Minnesota I130238516 (Twin Cities) (oxjob #3083, ZD
    # 29264). The one pair here that ROR relates: the System is the Twin Cities campus's ROR parent. But it is on
    # SUPER_SYSTEM_INSTITUTIONS, so no campus rolls up to it, and a string names it only when it says so (Kyle's rule,
    # 26 Oct 2026: a ROR child never brings its parent). Its ROR labels "Universidad de Minnesota" and "Université du
    # Minnesota" are the campus's name, so the chooser keeps the System beside the campus on strings that name only
    # the campus ("Department of Microbiology, University of Minnesota, Minneapolis"). The System goes when, with the
    # campus's names cut out, nothing names the System ("University of Minnesota System", "Regents of the University
    # of Minnesota" keep both). The campus pattern stops before "system", so the System's own name is never cut.
    # The fold drops apostrophes and keeps run-on words ("l'université du Minnesota" -> "luniversite du minnesota",
    # "University of MinnesotaMinneapolis"), so the campus pattern has no word boundary before "univ" or after the
    # state's name; it takes line-break hyphens ("Minne- sota", "Uni- versity") and the short forms "Univ. of Minn.",
    # "Univ of MN", "Minnesota U".
    (2800403580, 130238516,
     (rf"(?:univ\w*|unvi\w*|u\s?n\s?i\s?v\s?e\s?r\s?s\s?i\s?t\s?y|(?<![a-z])u|dai\shoc)\s(?:(?:of|od|o|f|de|du|do|del|von|di)\s)?"
                rf"(?:{_MN}|minn\b|mn\b)(?!s?\s?(?:state\s)?sys)|(?<![a-z]){_MN}\s(?:univ\w*|u(?![a-z]))"
                r"|(?<![a-z])umn(?![a-z])(?!\ssys)|twin\scities\scampus|minnesota\s?大学|明尼苏达大学|университет\sминнесот"),
     (rf"{_MN}s?\s?(?:state\s)?sys|(?<![a-z])umn\ssys|(?<![a-z])u\sof\sm\ssys|regents")),
    # Chemijos institutas I4405293329 < Vilnius University I173212132 (oxjob #3758, ZD 30011). The names don't nest;
    # they coincide: the inner one is ROR 004p1c773 (added 11 Dec 2026, inactive), the Lithuanian Academy of Sciences'
    # Institute of Chemistry (A. Goštauto 9), which became part of the Center for Physical Sciences and Technology (FTMC,
    # its lineage parent here) in 2010. Its ROR label "Institute of Chemistry" is also the name of Vilnius University's
    # own Institute of Chemistry (Faculty of Chemistry and Geosciences, Naugarduko 24), so the 17 Dec 2026 sweep kept it
    # beside VU on 245 strings that name only VU's institute ("Institute of Chemistry, Vilnius University, Vilnius,
    # Lithuania"), and those works rolled up to FTMC. The institute goes when, with VU's names cut out, nothing names
    # the Academy's institute or FTMC: its street (Goštauto and its spellings), the Academy, the old postcodes 2600 and
    # 01108, FTMC's names. The cut keeps every other id, FTMC's own included.
    (4405293329, 173212132,
     (r"\bvilni(?:us|aus)\s(?:state\s)?univ\w*|\buniv\w*\s(?:of\s)?vilni(?:us|aus)\b|\bnaugarduko\b"
                r"|faculty\sof\schemistry\sand\sgeosci\w*|chemijos\sir\sgeomoksl\w*"),
     (r"\bg\w{0,3}\s?\w{0,2}ta[un]t[ou]\b|\bgsauto\b|academy\sof\ssci\w*|\bacad\w*\ssci\w*|moksl\w*\sakademij\w*|\bakademijos\b"
                r"|\b(?:lt\s)?2600\b|\b(?:lt\s)?01108\b|chemistry\sand\schemical\stechnology|chemijos\sir\schemines"
                r"|\bcent(?:er|re)\s(?:for|of)\sphysical|physical\s(?:and\stechnolog\w*\s)?sci\w*\sand\stechnolog|\bftmc\b"
                r"|fiziniu\sir\stechnologijos")),
    # Union University I4210105304 (Univerzitet Union, Belgrade, union.edu.rs, ROR 01p8d4t94) < Univerzitet Union Nikola
    # Tesla I4210120853 (UUNT, Belgrade, unt.edu.rs, ROR 02kgjn162) (oxjob #4094, ZD 31216). The names don't nest;
    # they coincide: UUNT's name holds "Union" and its strings say "Union University -Nikola Tesla" or "University
    # Union, Nikola Tesla", so the chooser keeps Union University beside UUNT on strings that name only UUNT ("University
    # Union Nikola Tesla, Faculty of Informatics and Computer Science, Cara Dušana 62-64, 11158 Belgrade"; 78 such
    # strings on 27 Dec 2026, all beside UUNT). Union University goes when, with UUNT's names cut out, nothing names it
    # or its own faculties: "Union" beside a university word, union.edu, Računarski fakultet (RAF), its banking academy,
    # "dr Lazar Vrkatić". Strings that say only "Univerzitet Union" keep whatever the chooser gave (some are UUNT's
    # faculties by a short name). The fold drops apostrophes, so "University''Union-Nikola Tesla" reads
    # "universityunion nikola tesla": the UUNT pattern has no word boundary before "union". No ROR relationship.
    (4210105304, 4210120853,
     (r"union\s(?:univ\w*\s)?(?:nikola|n)\stesla\b|\bnikola\stesla\s(?:univ\w*\s)?union\b|\buunt\b|\bunt\sedu\b"
                r"|унион\s(?:никола|н)\sтесла|никола\sтесла\s(?:универзитет\w*\s)?унион"),
     (r"\bunion\s(?:univ\w*|sveucilist\w*)|\b(?:univ\w*|sveucilist\w*)\s(?:of\s)?union\b|\bunion\sedu\b"
                r"|racunarski\sfakultet|\braf\b|bankarsk\w*\sakademij|banking\sacademy|\bvrkatic\b"
                r"|унион\sуниверзитет|универзитет\w*\sунион|рачунарски\sфакултет")),
    # North Sumatra Islamic University I4210096893 (Universitas Islam Sumatera Utara, UISU, private, uisu.ac.id, ROR
    # 00tas1680) < Universitas Islam Negeri Sumatera Utara I4210137904 (UINSU, the state Islamic university, formerly
    # IAIN SU, uinsu.ac.id, ROR 03z1wm043), both in Medan (oxjob #4297, ZD 31615). The names don't nest; they coincide
    # but for one word: "Negeri" (state) is the only word UINSU's name has that UISU's lacks, so the chooser keeps UISU
    # beside UINSU on strings that name only UINSU ("Faculty of Public Health, Universitas Islam Negeri Sumatera Utara,
    # Indonesia"; 3,283 such strings on 10,371 works on 30 Dec 2026, none curated). UISU goes when, with UINSU's names
    # cut out (Negeri and its typos, UIN SU / UINSU / IAIN SU, State Islamic University of North Sumatra), nothing names
    # UISU: "Universitas Islam Sumatera Utara", UISU, North Sumatra Islamic University, Islamic University of North
    # Sumatra ("Universitas Islam Sumatera Utara (UINSU)" keeps both). No ROR relationship between the two.
    (4210096893, 4210137904,
     (rf"islam(?:ic|i)?\s?{_NEG}\s?(?:islam\s|uin\s)?(?:{_SUM}\s?utara|sumut\b)|universitas\s{_NEG}\sislam\s{_SUM}\sutara"
                rf"|\buin\s{_SUM}\s?utara|\buin\ssu\b|\buinsu\b|\buin\ssumut\b|\biain\ssu\b|\biain\s{_SUM}\sutara"
                rf"|institut\sagama\sislam\s{_NEG}\s{_SUM}\sutara|universitas\sislam\s{_NEG}\smedan\b|\buin\smedan\b"
                rf"|state\sislamic\suniv\w*\s(?:of\s)?(?:north\s?{_SUM}|{_SUM}\sutara)"
                rf"|north\s{_SUM}\s(?:state\sislamic|islamic\sstate)\suniv|islamic\sstate\suniv\w*\s(?:of\s)?north\s{_SUM}"),
     (rf"universitas\sislam\s{_SUM}\s?utara|\buisu\b|north\s{_SUM}\sislamic\suniv"
                rf"|islamic\suniv\w*\s(?:of\s)?(?:north\s{_SUM}|{_SUM}\sutara)|\buniv\w*\s(?:of\s)?islam\s(?:north\s)?{_SUM}")),
]
# A string the fold above reads as the outer name but whose punctuation splits it into the outer name and the inner
# one: "Université Tunis El Manar/Université de Tunis" folds to "universite tunis el manar universite de tunis", where
# Tunis El Manar's optional trailing "universite" takes the next clause's first word and hides "Université de Tunis".
# These patterns run on the clause copy (`_clauses`: folded, but , ; / | kept as " , ") and keep both when they match.
# Each came from strings an outside review found and desk restored to both ids (4 Dec 2026).
NESTED_KEEP = {
    # a whole clause that is "University of Tunis", "Université de Tunis" or "Tunis University", the next clause not
    # "El Manar" ("Faculty of Sciences Tunis El Manar, University of Tunis"); or "Université de Tunis" right after a
    # separator that follows "Manar" ("Université Tunis El Manar/Université de Tunis BP 37")
    (108714496, 63596082): rf"(?:^|,)\s?(?:{_U}\s(?:of\s|de\s)?tunis|tunis\s{_U})\s?(?:,|$)(?!\s?(?:el\s?|al\s)?manar)"
                           rf"|manar\s,\s{_U}\s(?:of|de)\stunis\b(?!\s(?:,\s)?(?:el\s?|al\s)?manar)",
    # "China University of Geosciences, Beijing, Wuhan": both campuses named
    (3124059619, 3125743391): r"geosci\w*\s(?:,\s)?(?:beijing|peking)\s(?:,\s)?(?:and\s)?wuhan\b",
}
NESTED_TAG = "nested3"  # appended to matcher_version (every row) and to decider (rows where an inner name was dropped);
#                         nested2 (5 Dec 2026) lacked REGION_LABELS (oxjob #4571);
#                         nested1 (4 Dec 2026) lacked NESTED_KEEP, "U. della Svizzera italiana" and "University of
#                         Medicine Sciences"


# Region labels (oxjob #4571, ZD 31996): an institution whose ROR label is also the name of the region it governs.
# Comunidad de Madrid I4210139293 (ROR 040scgh75, the regional government) has the English label "Community of
# Madrid", which addresses print as the region: "Universidad Politécnica de Madrid, Community of Madrid, Spain",
# "Hospital Universitario 12 de Octubre, Madrid, Community of Madrid, Spain". The chooser keeps the government on such
# strings (230 of the 607 strings it gave I4210139293 with that phrase on 1 Jan 2027; RAS curations fixed those). The
# id goes when every clause naming the region is that name alone (a postcode and Spain may follow), the first clause
# is not it, and nothing in the string names a government body (`body`, on the folded copy): a consejería or ministry,
# a directorate, the health service (SERMAS, SUMMA 112), the transfusion centre, a regional office, laboratory or
# programme, a health centre. A bare "Community of Madrid" and "Blood Center of the Community of Madrid" keep it, as
# does an unpunctuated line ("Sport Medical Center Madrid Community of Madrid Spain"), which is the answer before this
# rule; so `body` errs toward keeping. Only drops, and only the listed id; every other id passes through in its order.
_MAD_BODY = (r"consejer|minist|\bcounc?il\b|counsel|direct|direcci|subdirec|\bgeneral\soffice|health\sdep|dep\w*\sof\s"
             r"(?:health|family|education|economy|environment|social|culture|public\shealth)\b|\bdept\sof\spublic\shealth|"
             r"health\sserv|servicio\smadrile|sermas|summa|transfus|blood|regional|public\shealth\slab|commission|"
             r"govern|gobierno|agency|agencia\s(?!estatal)|museum|museo|transplant|social\sserv|social\saffairs|"
             r"care\smanagement|smok|tobacco|tabaqu|mental\shealth\sserv|health\scent|centro\sde\ssalud|primary\s"
             r"(?:health\s)?care|atencion\sprimaria|gerencia|emerit|imidra|madrid\shealth|comunidad\sde\smadrid|"
             r"teaching\scorps|early\scare|programm?e?\s(?:for|research)|technology\sassessment|\bfespi\b|association|"
             r"hemophilia|cluster|sport\s?medic|koplowitz|\bsti\sclinic|hospital\sprovincial|teaching\sunit|"
             r"coordinat|epidemiolog\w*\s(?:area|dep|serv|unit|branch|section)|area\sof\sepidemiolog|surveill|"
             r"agricultur\w*\sresearch\sserv|\beia\b|environmental\simpact|statistic\w*\sinstitute|institute\sof\sstatistic|"
             r"inspect|\bvice\b|secretar|\bcam\b|\bsalud\smadrid\b|madrid\sorg\b")
REGION_LABELS = {
    # id: (the region's name as the clause copy prints it, words that make the string name the body)
    4210139293: (r"(?:the\s)?(?:autonomous\s)?(?:community|comunity)\sof\smadrid", _MAD_BODY),
}


def region_label(s, ids):
    """oxjob #4571: drop a listed region-label id (REGION_LABELS) when the string prints its name only as the region
    in an address: every clause that names it is the name alone (postcode and country may follow), the first clause
    is not it, and no government-body word appears. Other ids pass through unchanged, in their order."""
    ids = list(ids)
    listed = [int(i) for i in ids if int(i) in REGION_LABELS]
    if not listed:
        return ids
    cl = [c.strip() for c in _clauses(s or "").split(",")]
    f = _folded(s or "")
    drop = set()
    for i in listed:
        place, body = REGION_LABELS[i]
        where = [k for k, c in enumerate(cl) if re.search(place, c)]
        alone = rf"{place}(?:\s(?:es\s)?\d{{5}})?(?:\s(?:spain|espana))?(?:\s\d{{5}})?"
        if where and where[0] > 0 and all(re.fullmatch(alone, cl[k]) for k in where) and not re.search(body, f):
            drop.add(i)
    return [i for i in ids if int(i) not in drop]


def _clauses(s):
    """The folded string with its clause separators kept: "Tunis El Manar, University of Tunis" -> "tunis el manar ,
    university of tunis"."""
    t = re.sub(r"[;/|]", ",", fold(s).lower())
    t = re.sub(r"\s*,[\s,]*", " , ", re.sub(r"[^\w,]|_", " ", t))
    return re.sub(r"\s+", " ", t).strip()


def nested_name(s, ids):
    """oxjob #2595: drop the inner institution of a listed nested-name pair (NESTED_PAIRS) when the chooser kept both,
    the string names the outer one, and the inner one's name is nowhere in the string outside the outer one's (nor in
    a clause NESTED_KEEP finds); then region_label (oxjob #4571). Other ids pass through unchanged, in their order."""
    ids = region_label(s, ids)
    chosen = {int(i) for i in ids}
    pairs = [p for p in NESTED_PAIRS if p[0] in chosen and p[1] in chosen]
    if not pairs:
        return ids
    f = _folded(s or "")
    drop = {inner for inner, outer, outer_re, inner_re in pairs
            if re.search(outer_re, f) and not re.search(inner_re, re.sub(outer_re, " # ", f))
            and not ((inner, outer) in NESTED_KEEP and re.search(NESTED_KEEP[(inner, outer)], _clauses(s or "")))}
    return [i for i in ids if int(i) not in drop]
