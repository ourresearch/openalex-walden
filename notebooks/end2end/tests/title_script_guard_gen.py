#!/usr/bin/env python3
"""oxjob #3108: one source for CreateWorksBase's title_script_guarded_language (the title-script language guard).

The notebook's function is this module's `fn` output, character for character (test_title_script_guard.py checks it);
oxjobs #3108 ran the same text as its dry run and its unit cases (title_script_guard_cases.py) on Databricks. To change
the rule: edit here, regenerate the function (`python3 title_script_guard_gen.py fn`), paste it over the notebook's,
dry-run it, and draw a fresh sample. Usage:
  gen_guard.py guard T A L CURATED TYPE   -> the guarded language (L unchanged unless the rule fires)
  gen_guard.py script T                   -> the title's dominant script code or NULL
  gen_guard.py pick T A                   -> the script's language the rule would serve (no gate)
  gen_guard.py fn                         -> the CREATE OR REPLACE FUNCTION text for the notebook
"""
import sys

PREFILTER = r"[\\x{0370}-\\x{03FF}\\x{0400}-\\x{052F}\\x{0530}-\\x{1CFF}\\x{1F00}-\\x{1FFF}\\x{2E80}-\\x{9FFF}\\x{AC00}-\\x{D7AF}\\x{F900}-\\x{FAFF}]"

# (code, regex class of the script's characters) in test order; Jpan / Kore first (they include Han).
SINGLE = [
    ("Cyrl", r"\\p{IsCyrillic}"), ("Arab", r"\\p{IsArabic}"), ("Grek", r"\\p{IsGreek}"), ("Hebr", r"\\p{IsHebrew}"),
    ("Thai", r"\\p{IsThai}"), ("Geor", r"\\p{IsGeorgian}"), ("Armn", r"\\p{IsArmenian}"), ("Deva", r"\\p{IsDevanagari}"),
    ("Beng", r"\\p{IsBengali}"), ("Sinh", r"\\p{IsSinhala}"), ("Taml", r"\\p{IsTamil}"), ("Telu", r"\\p{IsTelugu}"),
    ("Knda", r"\\p{IsKannada}"), ("Mlym", r"\\p{IsMalayalam}"), ("Gujr", r"\\p{IsGujarati}"), ("Guru", r"\\p{IsGurmukhi}"),
    ("Orya", r"\\p{IsOriya}"), ("Laoo", r"\\p{IsLao}"), ("Khmr", r"\\p{IsKhmer}"), ("Mymr", r"\\p{IsMyanmar}"),
    ("Tibt", r"\\p{IsTibetan}"), ("Ethi", r"\\p{IsEthiopic}"), ("Thaa", r"\\p{IsThaana}"), ("Mong", r"\\p{IsMongolian}"),
    ("Syrc", r"\\p{IsSyriac}"),
]
CLASS = dict(SINGLE)
CLASS["Jpan"] = r"\\p{IsHan}\\p{IsHiragana}\\p{IsKatakana}"
CLASS["Kore"] = r"\\p{IsHan}\\p{IsHangul}"
CLASS["Hani"] = r"\\p{IsHan}\\p{IsHiragana}\\p{IsKatakana}"  # abstract test: a Han title's abstract may hold kana

# The languages written in each script (a served value in the list is never touched).
ALLOWED = {
    "Jpan": "ja", "Kore": "ko",
    "Hani": "zh ja ko yue wuu lzh gan hak nan cdo cjy hsn",
    "Cyrl": "ru uk be bg sr mk kk ky mn tg tt ba cv ce os sah ab av kv udm mhr mrj myv xal lez krc kbd tyv uz az tk bs sh "
            "cnr cu orv rue inh bxr kaa kjh alt ady dar lbe tab koi ro mo ug evn ude ket yrk niv ckt udi dng ttt crh gag tly",
    "Arab": "ar fa ur ps ku ckb ug sd ks pnb ms azb az bal arz ary arq aeb afb apc ajp acm acw acx acf glk mzn lrc ota prs "
            "pbu pst skr khw bqi sdh hac tr uz tk kk ky ha sw bft bej kvx apd ayl ars acq abv shu ssh auz aao ayp bsk brh hno tg",
    "Grek": "el grc gmy pnt tsd cpg", "Hebr": "he yi lad arc jrb iw hbo jpr yhd aij sam tmr jye",
    "Thai": "th pi sa nod tts sou lo kxm", "Geor": "ka xmf sva lzz oge bbl", "Armn": "hy xcl axm hyw",
    "Deva": "hi mr ne sa mai bh bho new kok gom dty awa mag doi sd ks pi brx bra hne raj mwr sat bjj gbm kfy anp tdg thl sck hoc unr kru",
    "Beng": "bn as bpy mni sa syl ctg rkt sat kha grt", "Sinh": "si pi sa", "Taml": "ta sa bfq kfa",
    "Telu": "te sa gon lmn kxv", "Knda": "kn tcy kok gom sa bfq kfa kfi bhd", "Mlym": "ml sa tcy pcg kfi",
    "Gujr": "gu sa kfr vav bhb", "Guru": "pa", "Orya": "or sa sat spv", "Laoo": "lo pi th tts kjg",
    "Khmr": "km pi sa", "Mymr": "my shn mnw ksw pi kac pwo blk rki tvn", "Tibt": "bo dz xsr sip lbj bft adx kjz khg",
    "Ethi": "am ti gez tig byn har sgw gru om", "Thaa": "dv", "Mong": "mn mnc xwo sjo cmg evn mvf",
    "Syrc": "syr arc aii cld syc tru",
}
FIXED = {"Jpan": "ja", "Kore": "ko", "Grek": "el", "Thai": "th", "Geor": "ka", "Armn": "hy", "Sinh": "si", "Taml": "ta",
         "Telu": "te", "Knda": "kn", "Mlym": "ml", "Gujr": "gu", "Guru": "pa", "Orya": "or", "Laoo": "lo", "Khmr": "km",
         "Mymr": "my", "Thaa": "dv", "Tibt": "bo", "Mong": "mn", "Syrc": "syr", "Ethi": "am"}
# Kanji written far more in Japanese than in Chinese titles: of the hand-picked shinjitai list, the 130 that occur
# in >= 3x as many ja- as zh-served Han-only titles (and >= 20 ja titles) on night 12-08 (03_validate_pick / charstat).
JP_ONLY_KANJI = "査説総蔵発訳巻伝経県雑検実関図徳済釈浜児気続観対験応証読歴円抜権戦弁覧収変価臓鉄仏増転広覚黒縁帯薬労両歩歳団処営専斎鉱瀬荘呉浄辺稲単値霊竜売様恵従齢銭壌縄聴緑剤暦頼髄効庁険継剣拝廃焼騒歯繊挿謡縦巣渉択挙酔渋弾摂圏賛鋳髪遅獣譲涙弐錬揺駅拠駆砕剰捜払毎黙畳舗猟戻塁"

# Han characters effectively never in Japanese titles: >= 2,000 zh-served and <= 1/300 as many ja-served kanji-only
# titles on night 12-08 (866 characters; simplified forms and Chinese function words). A Han title is served zh only
# when it holds one (design: bar draw seed 3108062 moved a kanji-only Keio title to zh).
ZH_ONLY_HAN = "的业发实对论为术动设应关于课经创电谈进机题现计开语产记读评长质从我农个构问务义视结统时变专观报传济调后书习导疗资强响试是职场验风护运养师价艺测说讨东标培战联纪访议种识网规转环态组间优乐气县节广两维查话诗华图级复综总历无际营选临员过线值细类证讲范马药爱车检让尔准处势红增剧启团认层预权项监划阳领办协热园届步备快汉词异乡达见几军张压游单织门苏训编头径亚较兴简审续举难络录氧译带决离据础抓样险龙闻绿积把财别馆诊云镇队则剂极铁销矿宁坚连赛采银脑谱措脉确卫罗杂责阅伤释树远庆飞钢你戏费众练谐苯们赏还灵约给显站劳适卡边奖获稳厂兰载择桥陈竞么归召寻贯围丽侧换输纳执鉴笔坛刘满户减酶扬顾补误镜肠挥努煤严辑库鲁彻阶软贵什托损浙贸份亲荣烯怀氨泽遗听肿挑隐伦冲暨握肾拟鱼键胶灾趋负针缘碳胺孩辉杨频岛怎胜吗丰污沉轮晚这仪宫击轻继钱汇伍盐找绩扩圆妇购纤绝贫觉酯忆迁顺纲纸诚册盘绘错氮丝辅终蓝磷绍扎货订废齐驱邓陆氯酮谁吴铜谋酰韩链览俄诉榷粮铸诺伟岗阴迹颈赢孙奋块润鸡倾贝售岁弹唑紧贷圣缩囊饮尝渗码轨赵辩赋宽脏谢沟靠摄诱杰乌辽莱杀逻陕储须恶杆烷败贴剑纺帮郑揭浆艾许贡鲜厅氢搞炼饰愿诞胰羟烧蕴氟卖浓晓纯锦毕币锋圳该饲抢哪刍框龄顶妈欢挖钟凤筹汤碱贺栏產鸟洁奶萨闭刚请俱邮顿亿锡钠锁墙腾仿纵迈忧钙绕硅酚滨轴阐灭跑芬净涉阵另菲啶肃扫渔买苷驾岭喻凯丛纠玛窗钻缓铝纷锌跃霉硕唤债壳递鸣闪厦蹈偿撑额宾弗荧扰缝舆讯颗询违畅涂悬闲巢惊崛虑赞伪竭惯蚀玻宪牵埃锅讼蒂喷弃每诠肤拼渐颁钓焊颜锐耦邻绪尘肽挂爸签辐筛涛雾纹醛叫啉乔咨桩颅渊舰旱穷泵滤窥赖冯鸿婴铅驻纽绎磺帕钾罚诸艰搏贤篮斋弈莲恢贾夯夺沪橡卢兽叠吕粤坝飘她狠谊芯劲袭绵仓绽荡沧隧溃溴娱瑰韦拥炸衔它谨眸榜矫朵胀谜萧阔涨摆铃咏苹荐咪摇醚辆您碘苍饭壶铺鄂颂页辟吧闽赔迟阱伙螨侨兹艳账铭冻掠夹碰锻侦鹰疡懂疯傲歧玫荆烃骗钛诀暂脸阈驰烂鹤垦浒扭疮贪齿驶谓鹏巩孢镁枪镍赚瘦仅垃圾纱鸭帜窦闯砖滩拖铂氰赣沥拨瑟铬嗪垄冈扑虾嬗滚渝剩赠毁闸冀锰骚敌嘧黔亏犹骑钥赎狱偷汶掺凹蝇亟叹泻啡宠逊馈胁萍谭匙擎妆颠惩鹅祸窑钩镉抚靶琼凭喹诵颖镀钉萘讽轼瘀闹枣抛桌贿"

# Languages written mainly in each script: a served language whose script's letters appear in the title is kept even
# when another script dominates (bar draw seed 3108062: a Korean title quoting a Japanese title, a Japanese notice of
# a Russian book).
OWN_SCRIPT = [("ko", r"\\p{IsHangul}"), ("ja", r"\\p{IsHiragana}\\p{IsKatakana}"),
              ("ru uk be bg sr mk kk ky mn tg tt ba cv ce os sah", r"\\p{IsCyrillic}"),
              ("ar fa ur ps ckb ug sd arz", r"\\p{IsArabic}"), ("el grc", r"\\p{IsGreek}"),
              ("he yi", r"\\p{IsHebrew}"), ("th", r"\\p{IsThai}"), ("ka", r"\\p{IsGeorgian}"), ("hy", r"\\p{IsArmenian}"),
              ("hi mr ne sa", r"\\p{IsDevanagari}"), ("bn as", r"\\p{IsBengali}"), ("si", r"\\p{IsSinhala}"),
              ("ta", r"\\p{IsTamil}")]

def own_script_in_title(t, l):
    whens = " ".join(f"WHEN {l} IN ({', '.join(repr(x) for x in langs.split())}) THEN {t} RLIKE '[{cls}]'"
                     for langs, cls in OWN_SCRIPT)
    return f"coalesce(CASE {whens} END, FALSE)"

def n_class(t, cls):
    return f"length(regexp_replace({t}, '[^{cls}]', ''))"

def script_expr(t):
    n = f"length(regexp_replace({t}, '[^\\\\p{{L}}\\\\p{{M}}]', ''))"
    whens = [
        f"WHEN {n_class(t, r'\\p{IsHiragana}\\p{IsKatakana}')} > 0 AND {n_class(t, CLASS['Jpan'])} >= 0.8 * n THEN 'Jpan'",
        f"WHEN {n_class(t, r'\\p{IsHangul}')} > 0 AND {n_class(t, CLASS['Kore'])} >= 0.8 * n THEN 'Kore'",
        f"WHEN {n_class(t, r'\\p{IsHan}')} >= 0.8 * n THEN 'Hani'",
    ] + [f"WHEN {n_class(t, cls)} >= 0.8 * n THEN '{code}'" for code, cls in SINGLE]
    body = "CASE WHEN n < 8 THEN NULL\n      " + "\n      ".join(whens) + "\n    END"
    return (f"CASE WHEN {t} IS NULL OR NOT {t} RLIKE '{PREFILTER}' THEN NULL\n"
            f"  ELSE element_at(transform(array({n}), n ->\n    {body}), 1) END")

def pick_expr(t, a, s="sc"):
    """The language the rule serves for script s (a lambda variable), from the title t and abstract a."""
    fixed = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in FIXED.items())
    # Cyrillic: letters of the title and the abstract's first 1,000 characters (the abstract is Cyrillic or absent here).
    # Design draw seed 3108060 (8 Dec): a Bulgarian title without ъ, an Uzbek one without ў and a Ukrainian title whose
    # abstract holds і were served ru; no evidence for any one language -> NULL (the guard leaves the language alone).
    x = f"concat_ws(' ', {t}, substr({a}, 1, 1000))"
    cyr = (f"CASE WHEN {x} RLIKE '[ѣѳѵѢѲѴ]' THEN CASE WHEN {x} RLIKE '[ѫѪ]' THEN 'bg' ELSE 'ru' END\n"
           f"        WHEN {x} RLIKE '[ұҰ]' OR ({x} RLIKE '[әӘ]' AND {x} RLIKE '[қғңөүһҚҒҢӨҮҺ]')\n"
           f"          OR ({x} RLIKE '[іІ]' AND {x} RLIKE '[қғңөүһҚҒҢӨҮҺ]') THEN 'kk'\n"
           f"        WHEN {x} RLIKE '[ҷӣӯҶӢӮ]' THEN 'tg'\n"
           f"        WHEN {x} RLIKE '[ўЎ]' AND {x} RLIKE '[іІ]' AND NOT {x} RLIKE '[ҳқғҲҚҒ]' THEN 'be'\n"
           f"        WHEN {x} RLIKE '[ўҳқғЎҲҚҒ]' AND NOT {t} RLIKE '[ыщЫЩ]' THEN 'uz'\n"  # Uzbek Cyrillic has no ы / щ: a Russian title
           f"        WHEN {x} RLIKE '[іїєґІЇЄҐ]' THEN 'uk'\n"
           f"        WHEN {x} RLIKE '[ѓќѕЃЌЅ]' THEN 'mk'\n"
           f"        WHEN {x} RLIKE '[ђћЂЋ]' THEN 'sr'\n"
           f"        WHEN {x} RLIKE '[џљњјЏЉЊЈ]' THEN CASE\n"
           f"          WHEN {x} RLIKE '(?iu)(^|[\\\\s(«\"„])(во|врз|кон|овој|оваа)(\\\\s|$)|(?iu)\\\\p{{L}}{{3}}(иот|ите)(\\\\s|$|[,.:;])' THEN 'mk'\n"
           f"          WHEN {x} RLIKE '(?iu)(^|[\\\\s(«\"„])(у|је|између|према|који|које|код)(\\\\s|$|[,.:;])' THEN 'sr' END\n"
           f"        WHEN {x} RLIKE '[ңҢ]' THEN 'ky'\n"
           f"        WHEN {x} RLIKE '[өүӨҮ]' THEN 'mn'\n"
           f"        WHEN {x} RLIKE '(?iu)[а-я]{{2}}(ын|ийн)(\\\\s|$|[,.:;])' AND {x} RLIKE '(?iu)(уу|ээ|аа|оо|ий[гн])' THEN NULL\n"
           f"        WHEN {x} RLIKE '[ыэёЫЭЁ]' THEN 'ru'\n"
           f"        WHEN {x} RLIKE '[ъЪ][^еёюяЕЁЮЯ]|[ъЪ]$|(?iu)(ване|яне|ране)(\\\\s|$|[,.:;])' THEN 'bg'\n"
           f"        WHEN {x} RLIKE '(?iu)(ий|ый|ая|ое|ые|ого|его|ому|ых|ую|ться|ется|ются)(\\\\s|$|[,.:;)])' THEN 'ru'\n"
           f"        END")
    arab = (f"CASE WHEN {t} RLIKE '[ٹڈڑںےۓہ]' THEN 'ur'\n"  # ہ (U+06C1, heh goal): Urdu's own heh
            f"        WHEN {t} RLIKE '[ڵڕۆێ]' THEN 'ckb'\n"
            f"        WHEN {t} RLIKE '[ټډړږښځڅۍ]' THEN 'ps'\n"
            f"        WHEN {t} RLIKE '[ۇۈۋ]' THEN 'ug'\n"
            f"        WHEN {t} RLIKE '[پچژگ\\\\x{{200C}}]' THEN 'fa'\n"
            f"        WHEN {t} RLIKE '[ةى]|(^|\\\\s)(في|فی|من|على|علی|إلى|الى|الی|عن|مع)(\\\\s|$)' THEN 'ar'\n"
            f"        WHEN {t} RLIKE '(^|\\\\s)(در|از|به|با|برای|بر|این|که|را|های|است|میان)(\\\\s|$)' THEN 'fa'\n"
            f"        WHEN {t} RLIKE '[یک]' THEN 'fa'\n"
            f"        ELSE 'ar' END")
    hani = (f"CASE WHEN coalesce(substr({a}, 1, 3000), '') RLIKE '[\\\\p{{IsHiragana}}\\\\p{{IsKatakana}}]' THEN 'ja'\n"
            f"        WHEN {t} RLIKE '[{JP_ONLY_KANJI}]' THEN 'ja'\n"  # a Japanese-only form beats a Chinese-only character
            f"        WHEN {t} RLIKE '[{ZH_ONLY_HAN}]' THEN 'zh' END")
    return (f"CASE {s} {fixed}\n"
            f"      WHEN 'Hani' THEN {hani}\n"
            f"      WHEN 'Cyrl' THEN {cyr}\n"
            f"      WHEN 'Arab' THEN {arab}\n"
            f"      WHEN 'Hebr' THEN CASE WHEN {t} RLIKE '[\\\\x{{05F0}}-\\\\x{{05F2}}]' THEN 'yi' ELSE 'he' END\n"
            f"      WHEN 'Beng' THEN CASE WHEN {t} RLIKE '[ৰৱ]' THEN 'as' ELSE 'bn' END\n"
            f"      WHEN 'Deva' THEN CASE WHEN {t} RLIKE 'ळ|च्या|आणि|मध्ये' THEN 'mr' WHEN {t} RLIKE 'हरू|हरु' THEN 'ne' ELSE 'hi' END\n"
            f"    END")

def allowed_case(s="sc"):
    parts = " ".join(f"WHEN '{k}' THEN array({', '.join(repr(x) for x in v.split())})" for k, v in ALLOWED.items())
    return f"CASE {s} {parts} END"

def certain_expr(a, s="sc"):
    """No abstract (under 20 letters), or an abstract at least half in the title's script."""
    a3 = f"coalesce(substr({a}, 1, 3000), '')"
    cls = " ".join(f"WHEN '{k}' THEN {n_class(a3, v)}" for k, v in CLASS.items())
    a_let = f"length(regexp_replace({a3}, '[^\\\\p{{L}}\\\\p{{M}}]', ''))"
    kana = n_class(a3, r"\\p{IsHiragana}\\p{IsKatakana}")
    return (f"({a_let} < 20 OR CASE WHEN {s} = 'Jpan' THEN {kana} >= 0.1 * {a_let}\n"
            f"        ELSE (CASE {s} {cls} END) >= 0.5 * {a_let} END)")

def guard_expr(t, a, l, curated, typ):
    a3 = f"coalesce(substr({a}, 1, 3000), '')"
    abs_kana = (f"({n_class(a3, r'\\p{IsHiragana}\\p{IsKatakana}')} >= 0.1 * "
                f"length(regexp_replace({a3}, '[^\\\\p{{L}}\\\\p{{M}}]', '')) AND length(regexp_replace({a3}, '[^\\\\p{{L}}]', '')) >= 20)")
    return (f"CASE WHEN coalesce({curated}, FALSE)\n"
            f"       OR coalesce({typ}, '') IN ('supplementary-materials', 'peer-review', 'reference-entry')\n"
            f"       OR {t} IS NULL OR NOT {t} RLIKE '{PREFILTER}'\n"
            f"       OR {t} RLIKE '【[^】]*(機械翻訳|Powered by NICT)' THEN {l}\n"
            f"  ELSE element_at(transform(array({script_expr(t)}), sc ->\n"
            f"    CASE WHEN sc IS NULL THEN {l}\n"
            f"      WHEN array_contains({allowed_case()}, coalesce({l}, '')) THEN {l}\n"
            f"      WHEN {own_script_in_title(t, l)} THEN {l}\n"
            f"      WHEN sc = 'Cyrl' AND length(regexp_replace({t}, '[^РС]', '')) >= 0.3 * length(regexp_replace({t}, '[^\\\\p{{L}}]', '')) THEN {l}\n"
            f"      WHEN {l} = 'en' AND sc IN ('Jpan', 'Hani') THEN {l}\n"            f"      WHEN coalesce({typ}, '') = 'book-review' AND sc NOT IN ('Jpan', 'Kore') THEN {l}\n"
            f"      WHEN sc NOT IN ('Hani', 'Jpan', 'Kore', 'Thai', 'Laoo', 'Khmr', 'Mymr', 'Tibt') AND NOT trim({t}) RLIKE '\\\\s' THEN {l}\n"
            f"      WHEN sc IN ('Grek', 'Hebr', 'Arab', 'Syrc', 'Armn', 'Geor', 'Ethi') AND coalesce({typ}, '') IN ('book-chapter', 'book') THEN {l}\n"
            f"      WHEN sc = 'Jpan' AND {l} = 'zh' AND NOT {abs_kana} THEN {l}\n"
            f"      WHEN NOT {certain_expr(a)} THEN {l}\n"
            f"      ELSE coalesce({pick_expr(t, a)}, {l}) END), 1) END")

FN_ARGS = ("w_title", "w_abstract", "w_language", "w_language_is_curated", "w_type")


def fn_text(name="title_script_guarded_language"):
    """The notebook's function (parameters prefixed w_: LANGUAGE is a keyword of CREATE FUNCTION itself)."""
    return (f"CREATE OR REPLACE FUNCTION {name}(\n"
            "    w_title STRING, w_abstract STRING, w_language STRING, w_language_is_curated BOOLEAN, w_type STRING\n"
            "  )\n  RETURNS STRING\n  RETURN\n" + guard_expr(*FN_ARGS) + ";")


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "guard":
        print(guard_expr(*sys.argv[2:7]))
    elif cmd == "script":
        print(script_expr(sys.argv[2]))
    elif cmd == "pick":
        print(f"element_at(transform(array({script_expr(sys.argv[2])}), sc -> {pick_expr(sys.argv[2], sys.argv[3])}), 1)")
    elif cmd == "fn":
        print(fn_text())
