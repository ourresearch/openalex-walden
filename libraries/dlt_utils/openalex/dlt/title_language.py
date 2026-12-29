"""oxjob #1965: which of an OJS record's titles is written in the language the record says the article is in.

An OJS (Open Journal Systems) record gives one title per language, in order of language code, English first, whatever
language the article is in, and names the article's language in dc:language. The first title is then a translation, and the
article's own page names the other one as its title (citation_title). So the record's title is the one that reads most like
its declared language; first_title_sql (the first usable title) stays the rule for every other record.

By the title's own text, not its xml:lang: Spark's XML reader gives an attribute only by reading the element as a struct,
and then 'Growth of <i>E. coli</i> in milk' becomes 'in milk' (Project MUSE: 460,793 such titles). The text does as well:
646 of 681 records right, the same as by xml:lang, where the first title was right on 298 (citation_title on the article's
own page, OJS records with 2+ titles drawn at random from the 43,213 read 14-23 Dec 2026). On 248 more, sealed until the
rule was final: 235 right against 112; 127 fixed, 4 broken.
OJS only: elsewhere two titles are often in ONE language (a chapter and its book, a title and its subtitle), and
the comparison then picks either: about 10 of 45 random changes were wrong.
A record that declares several languages (OJS: one per file) takes the first one, in its own order, that some title reads as (22 of 23 right).
Known miss: a Thai or Indonesian article whose record says 'eng'; its page shows the Thai title, we keep the English one.
The titles not chosen go to alternate_titles (CreateWorkAlternateTitles), except on ids with a placeholder host
(oai:ojs.pkp.sfu.ca:article/1; 4,462 of the 49,593 two-title OJS records read 14-23 Dec), which it skips."""
import collections
import functools
import re

import pyspark.sql.functions as F
from pyspark.sql.types import StringType

from openalex.dlt.repo_filters import _usable_title

OJS_ID_PATTERN = ":article/[0-9]+$"  # an OJS record's OAI id: oai:<host>:article/<n>
MIN_PROBABILITY = 0.02  # below this for every title, none is in that language: 0.02 scored 646 of 681, 0.2 640, 0.5 625
PLAIN_PROBABILITY = 0.9  # two titles in one language (en_US, en_GB): the first stays

# Two-letter code = the other codes that name the same language: ISO 639-2 in both its forms (ces/cze), withdrawn codes (iw),
# single varieties (cmn), from the CLDR alias table. Norwegian is one language here (a record says 'nor', its title 'nb-NO');
# 'kyr' is what some Kyrgyz journals send. Repo.py's normalize_language_code has no ces, ell, eus, fas, nld, ron, slk.
_SAME_LANGUAGE = """
    aa=aar ab=abk ae=ave af=afr ak=aka/fat am=amh an=arg ar=ara/arb as=asm av=ava ay=aym/ayr az=aze/azj ba=bak
    be=bel bg=bul bi=bis bm=bam bn=ben bo=bod/tib br=bre bs=bos ca=cat ce=che ch=cha co=cos cr=cre/cwd cs=ces/cze
    cu=chu cv=chv cy=cym/wel da=dan de=deu/ger dv=div dz=adp/dzo ee=ewe el=ell/gre en=eng eo=epo es=spa et=ekk/est
    eu=baq/eus fa=drw/fas/per/pes/prs/tnf ff=fuc/ful fi=fin fj=fij fo=fao fr=fra/fre fy=fry ga=gle gd=gla gl=glg
    gn=grn/gug gu=guj/prp gv=glv ha=hau he=heb/iw hi=hin ho=hmo hr=hrv/scr ht=hat hu=hun hy=arm/hye hz=her ia=ina
    id=in/ind ie=ile ig=ibo ii=iii ik=esk/ipk io=ido is=ice/isl it=ita iu=ike/iku ja=jpn jv=jav/jaw/jw ka=geo/kat
    kg=kng/kon ki=kik kj=kua kk=kaz kl=kal km=khm kn=kan ko=kor kr=kau/knc ks=kas ku=kmr/kur kv=kom/kpv kw=cor
    ky=kir/kyr la=lat lb=ltz lg=lug li=lim ln=lin lo=lao lt=lit lu=lub lv=lav/lvs mg=mlg/plt mh=mah mi=mao/mri
    mk=mac/mkd ml=mal mn=drh/khk/mon mr=mar ms=may/msa/zsm mt=mlt my=bur/mya na=nau nb=nn/nno/no/nob/nor nd=nde
    ne=nep/npi ng=ndo nl=dut/nld nr=nbl nv=nav ny=nya oc=oci oj=ojg/oji om=gaz/orm or=ori/ory os=oss pa=pan pi=pli
    pl=pol ps=pbu/pus pt=por qu=que/quz rm=roh rn=run ro=mo/mol/ron/rum ru=rus rw=kin sa=cls/san sc=src/srd sd=snd
    se=sme sg=sag si=sin sk=slk/slo sl=slv sm=smo sn=sna so=som sq=alb/als/sqi sr=cnr/hbs/scc/sh/srp ss=ssw st=sot
    su=sun sv=swe sw=swa/swc/swh ta=tam te=tel tg=tgk th=tha ti=tir tk=tuk tl=fil/tgl tn=tsn to=ton tr=tur ts=tso
    tt=tat tw=twi ty=tah ug=uig uk=ukr ur=urd uz=uzb/uzn ve=ven vi=vie vo=vol wa=wln wo=wol xh=xho yi=ji/ydd/yid
    yo=yor za=zha/zyb zh=chi/cmn/zho zu=zul
"""
_TWO_LETTER = {code: two for two, codes in (w.split("=") for w in _SAME_LANGUAGE.split()) for code in codes.split("/")}


def language_code(code):
    """'es-ES', 'es_ES', 'spa', 'SPA ' -> 'es'; a language with no two-letter code keeps its own; None when there is none
    ('En français', 'No. 1' are prose, not 'en' and 'no')."""
    first = re.match(r"[a-z]{2,3}(?=$|[-_@,;/])", (code or "").strip().lower())
    return None if first is None or first[0] in ("und", "mul", "mis", "zxx") else _TWO_LETTER.get(first[0], first[0])


@functools.lru_cache(maxsize=1)
def _identifier():
    """(the model, the languages it can tell); loaded once a worker, only where a title needs it."""
    from py3langid.langid import MODEL_FILE, LanguageIdentifier
    model = LanguageIdentifier.from_model_file(MODEL_FILE, norm_probs=True)
    return model, frozenset(map(language_code, model.nb_classes))


def _probabilities(title):
    """{two-letter code: probability that the title is in that language}, its tags left out; {} for a title with no letters."""
    text = re.sub(r"</?[A-Za-z][^>]*>", "", title)
    found = collections.defaultdict(float)
    if any(c.isalpha() for c in text):
        for label, probability in _identifier()[0].rank(text):
            found[language_code(label)] += float(probability)
    return found


def declared_title(titles, declared):
    """The usable title (repo_filters._usable_title) that reads most like the first declared language any of them reads as;
    the first title when it plainly reads as it; None when there are not two usable titles, none reads as a declared
    language, or the model does not know the language (its title could be any of them).

    titles: an OJS record's dc:title values; declared: its dc:language values."""
    usable = [t for t in titles or [] if _usable_title(t)]
    if len(usable) < 2:
        return None
    languages = [d for d in map(language_code, declared or []) if d is not None]
    probabilities = [_probabilities(t) for t in usable] if languages else []
    for language in languages:
        if language in _TWO_LETTER.values() and language not in _identifier()[1]:
            return None
        scores = [p.get(language, 0.0) for p in probabilities]
        if scores[0] >= PLAIN_PROBABILITY:
            return usable[0]
        if max(scores) >= MIN_PROBABILITY:
            return usable[scores.index(max(scores))]
    return None


declared_title_udf = F.udf(declared_title, StringType())
