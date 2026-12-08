"""oxjob #3108: unit cases for CreateWorksBase's title_script_guarded_language, one or more per script and per skip.

(title, abstract, served language, language is curated, work type, expected language). Most titles are real records
from the bar and design draws (8 Dec 2026, seeds 3108060-3108063); the expected value is what the record's own text
says, or the served language where the guard must leave it alone. Run on Databricks by oxjobs #3108's
work/guard/run_cases.py (the function body itself, 8 Dec: all pass) and offline by test_title_script_guard.py.
"""
CASES = [
    # kana: one language
    ("書評と紹介 日本の近代化について", None, "ko", False, "article", "ja"),               # CiNii ko (W30070400's class)
    ("動物の體内に生ずる石に就て", None, None, False, "article", "ja"),                    # served null
    ("液体発酵培地と流発酵プロセスの最適化【JST・京大機械翻訳】", None, "zh", False, "article", "zh"),  # machine translation of a Chinese article
    ("太宰治의『春の盜賊』一考察", None, "ko", False, "article", "ko"),                   # hangul in the title: ko kept
    ("表示逆接的‘のに’与‘くせに’", None, "zh", False, "article", "zh"),                   # Chinese article about Japanese: no kana abstract
    ("北海道の縄文遺跡群について", "本論文は北海道の縄文遺跡群について検討するものである", "zh", False, "article", "ja"),
    ("日本の医療制度", "本文研究了日本医疗制度的发展历程与现状问题以及改革方向和建议", "ko", False, "article", "ko"),  # Chinese abstract
    ("八ヶ岳西麓の繩文住居", None, "en", False, "article", "en"),                         # served en on kana: #2900's
    ("書評と紹介 津野倫明著『長宗我部氏の研究』", None, "ko", False, "book-review", "ja"),   # W30070400: a Japanese review in a Japanese journal
    # Han
    ("药,材两用树种—苦木", None, "da", False, "article", "zh"),                          # W1029494844
    ("法學硏究第七卷總目次", None, "de", False, "other", "de"),                          # no Chinese-only or Japanese-only character: left
    ("日本経済史研究の課題", None, "pl", False, "article", "ja"),                          # kana -> Jpan anyway
    ("近代日本経済史研究", None, "pl", False, "article", "ja"),                           # Japanese-only form 経
    ("中国古代哲学思想研究", "これは中国の古代哲学についての研究である", "fr", False, "article", "ja"),
    ("经皮肾穿刺活组织检查102例分析", None, "en", False, "article", "en"),                 # served en on Han: #2656's
    ("药材两用树种苦木的研究", None, "zh", False, "article", "zh"),                       # already right
    ("苦木", None, "da", False, "article", "da"),                                        # under 8 letters
    ("講演要旨第3会場(製茶・成分・経営・栽培B)", None, "es", False, "article", "ja"),  # a Japanese-only form beats a Chinese-only character
    # Hangul
    ("愛國啓蒙運動期 藕泉 趙琬九와 大同敎運動", None, "zh", False, "article", "ko"),
    ("집광형 태양광 발전 동향", None, "en", False, "article", "ko"),
    # Cyrillic
    ("ДИСТАНЦИОННОЕ УПРАВЛЕНИЕ ГОРНОЙ ТЕХНИКОЙ", "Обеспечение безопасности ключевая задача при горных работах", "en", False, "article", "ru"),
    ("Ідіоми та складнощі їх перекладу", None, "id", False, "article", "uk"),
    ("Реклама у маркетингу", "Реклама мова ринку, за допомогою якої бізнес спілкується з клієнтами", "en", False, "article", "uk"),
    ("Анализ на диспечеризуемостта на системи за реално време", None, "en", False, "article", "en"),  # nothing decides: left
    ("Анализ на диспечеризуемостта на системи за реално време", "Годишник на Техническия университет, том 61, статия върху системите", "en", False, "article", "bg"),
    ("ХОРАЗМ ВИЛОЯТИДА ГАТ ТЕХНОЛОГИЯЛАРИ АСОСИДА СУВ ҲАВЗАЛАРИ МОНИТОРИНГИНИ ТАШКИЛ ҚИЛИШ", None, None, False, "article", "uz"),
    ("ФОНЕТСКО-ФОНОЛОШКИ СИСТЕМ ВО ГРАДСКИОТ ВИНИЧКИ ГОВОР", "Предмет на овој труд се фонетско-фонолошките карактеристики", "en", False, "article", "mk"),
    ("Утицај климатских промена на пољопривреду у Србији", None, "en", False, "article", "sr"),
    ("РАДИО СУРВАЛЖЛАГЫН УРАН ЧАДВАРЫН АСУУДАЛД", None, "en", False, "article", "en"),   # Mongolic endings without ө / ү: left
    ("ОРЧИН ҮЕИЙН ТОГТМОЛ ХЭВЛЭЛИЙН ЯРИЛЦЛАГЫН ГАРЧГИЙН ОНЦЛОГ", None, "en", False, "article", "mn"),
    ("ҚАЗАҚСТАННЫҢ ЭКОНОМИКАЛЫҚ ДАМУЫ ЖӘНЕ ОНЫҢ ПЕРСПЕКТИВАЛАРЫ", None, "en", False, "article", "kk"),
    ("РљСЂР°С‚РєРёР№ РѕР±Р·РѕСЂ РєРёС‚Р°Р№СЃРєРѕР№ Р»РёС‚РµСЂР°С‚СѓСЂС‹", None, "en", False, "article", "en"),  # CP1251 mojibake: left
    ("Предисловие", None, "en", False, "article", "en"),                                 # one word
    ("〔541〕塑性学の基礎理論, 〔Л.М.Качанов, Основы теорни пластичности, Гостехиэдат, Москва, 1956,стр.324,図210,360円", None, "ja", False, "article", "ja"),
    ("Волинський монітор", None, "pl", True, "other", "pl"),                            # curated
    ("Волинський монітор", None, "pl", False, "book-review", "pl"),                     # book review
    ("Волинський монітор", "This article is about the regional press in Volhynia and its history in the interwar period.", "en", False, "article", "en"),  # English abstract
    ("Волинський монітор", None, "pl", False, "other", "uk"),
    ("АКСИОЛОГИЧЕСКАЯ СУЩНОСТЬ МЕНЕЖМЕНТА В НОВОМ УЗБЕКИСТАНЕ", "Ушбу мақолада буюк аждодларимизнинг илмий мероси бугунги бошқарув тизимида", "en", False, "article", "ru"),  # ы in the title: not Uzbek
    ("ПЕДАГОГИК ТАДҚИҚОТЛАР МЕТОДОЛОГИЯСИ ВА МЕТОДЛАРИ", None, None, False, "article", "uz"),
    # Arabic script
    ("دراسة حالة الجمود الفكري شرح علمي تحليل", None, "de", False, "article", "ar"),
    ("مدل عوامل مؤثر بر زنجیره تأمین کسب و کارهای الکترونیک", None, "en", False, "article", "fa"),
    ("دراسة مقارنة لواقع قطاع السياحة بين الجزائر والمغرب في الفترة 2010-2019", None, "en", False, "article", "ar"),  # Latin digits are not Persian letters
    ("البعد التداولي في توقيعات هارون الرشید", None, "en", False, "article", "ar"),  # Arabic function word beats a Persian yeh
    ("توضیح قاعدۃ لا انکار فی مسائل الاجتہاد", None, "en", False, "article", "ur"),  # Urdu heh goal
    ("نظريات التجارة الدولية التقليدية والحديثة", None, "fr", False, "book-chapter", "fr"),   # chapter in an Arabic-script title
    # Greek and one-language scripts
    ("Βιολογικές δοκιμασίες για τον προκλινικό έλεγχο", None, "en", False, "article", "el"),
    ("ἀντιλέγω", None, "de", False, "book-chapter", "de"),
    ("ἀντιλέγοντες", None, "de", False, "article", "de"),                               # one-word headword
    ("ปัจจัยที่มีผลกระทบต่อคุณภาพชีวิต", None, "en", False, "article", "th"),
    ("კანდიდ ჩარკვიანის წერილი იოსებ სტალინს", None, "ru", False, "article", "ka"),
    ("Հայաստանի պատմության հարցեր", None, "ru", False, "article", "hy"),
    ("මෙම අධ්‍යයනයේ අරමුණ ශ්‍රී ලංකාවේ ඉතිහාසය", None, "eo", False, "article", "si"),
    ("બાંધણી વિસર્જન શૂન્યાવકાશ નવલિકામાં નારીચેતના", None, "en", False, "article", "gu"),
    ("மொழியியல் ஆய்வுகள் மற்றும் தமிழ் இலக்கியம்", None, "en", False, "article", "ta"),
    ("מחקר על תולדות העיר ירושלים", None, "en", False, "article", "he"),
    ("বাংলা সাহিত্যের ইতিহাস ও ঐতিহ্য", None, "en", False, "article", "bn"),
    ("मध्यकालीन भारत में राजनिति और सामजिक संरचना", None, "en", False, "article", "hi"),
    ("जागतिक तापमानवाढ, परिणाम आणि उपाययोजना", None, "omr", False, "article", "mr"),
    # nothing to do
    ("A study of rice yields in Asia", None, "en", False, "article", "en"),
    (None, None, "en", False, "article", "en"),
]
