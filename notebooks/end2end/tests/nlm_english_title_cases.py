"""oxjob #3220: unit cases for CreateWorksBase's nlm_english_title_language.

(title, served language, language is curated, the work's NLM-English title keys (None: the title's own key), a PubMed
record declares another language, expected language). Titles are real records from the class and the dry-run draws
(10 Dec 2026, seeds 3220060-3220062) or the #1857 scout's examples, and the skips. Run on Databricks by oxjobs #3220's
work/run_cases.py (the function body itself; 10 Dec: all pass) and checked for form by test_nlm_english_title.py.
"""
CASES = [
    ('Bruno Kisch (1890-1966) zum Andenken', 'de', False, None, False, 'de'),  # German title, NLM en: kept
    ('Die Essenz der Pädiatrischen Pflege', 'de', False, None, False, 'de'),  # German title, NLM en: kept
    ('Notes on the application of vitamin A in dermatology.', 'af', False, None, False, 'en'),  # W2345612596 (PMID 14866514)
    ('Ignorance pandemic.', 'af', False, None, False, 'en'),  # W4300562835
    ('Philippe Lasseur 1882-1946', 'fr', False, None, False, 'en'),  # W2045823896 (Science)
    ('Ondansetron', 'nl', False, None, False, 'en'),  # W4250903107 (Lancet)
    ('EUS in advanced esophageal cancer', 'br', False, None, False, 'en'),  # W2028689925 (served br)
    ('Hermann von Schrötter (1870-1928): Inventor of the Sealed Cabin', 'de', False, None, False, 'en'),
    ('AV nodal arrhythmias', 'no', False, None, False, 'en'),  # all-caps AV is no Norwegian av
    ('Juan José Rufilanchas Sánchez', 'es', False, None, False, 'en'),
    ('L’évaluation d’impact sur la santé pour la promotion de la santé, l’éducation pour la santé et l’apprentissage', 'fr', False, None, False, 'fr'),
    ('O-Mel-Inib: A Cancéro-pôle Nord-Ouest multicenter phase II trial of high-dose Imatinib mesylate in metastatic uveal melanoma', 'fr', False, None, False, 'en'),
    ('Pityriasis rosea in der Schwangerschaft: Eine Fallserie und Literaturübersicht', 'de', False, None, False, 'de'),
    ('Wünderlich ist nicht so Wunderbar: Bilateral Angiomyolipomas and Wünderlich Syndrome Requiring Emergency Embolization in a Patient without Tuberous Sclerosis', 'de', False, None, False, 'en'),
    ('Blutgerinnung – ein wichtiges Thema in der Perinatalmedizin', 'de', False, None, False, 'de'),
    ('Esperienze di switch a cariprazina in pazienti affetti da schizofrenia con ricorrenze', 'it', False, None, False, 'it'),
    ('Reply to Vavrova et al. Clin Chem Lab Med 2011;49:89–92', 'no', False, None, False, 'en'),
    ('Letter from J. Lee, M. D., D. D. S.', 'war', False, None, False, 'en'),
    ('Off-label use of targeted therapies in osteosarcomas: data from the French registry OUTC’S (Observatoire de l’Utilisation des Thérapies Ciblées dans les Sarcomes)', 'fr', False, None, False, 'en'),
    ('“Tomber dans les pommes” – can head injury cause brain damage?', 'fr', False, None, False, 'en'),
    ('Contribuciones relativas de las vías de transmisión de la COVID-19 entre el personal sanitario que presta atención a pacientes', 'es', False, None, False, 'es'),
    ('Retirada do leito após a descontinuação da ventilação mecânica: há repercussão na mortalidade e no tempo de permanência na unidade de terapia intensiva?', 'pt', False, None, False, 'pt'),
    ('TOTAL RUPTURE OF THE UMBILICAL CORD INTRA PARTUM.', 'la', False, None, False, 'en'),
    ('Effect of IL-6 on NO synthase', 'it', False, None, False, 'en'),  # IL / NO are no Italian il / no
    ('Brigit Hendrika Paula Van Der Werf-Messing', 'de', False, None, False, 'en'),
    ('Az emlősebészet 100 éve', 'hu', False, None, False, 'hu'),
    ('Wilhelm Reich nel dibattito psicoanalitico degli anni Trenta.', 'it', False, None, False, 'it'),
    ("Duchenne's muscular dystrophy.", 'af', False, None, False, 'en'),
    ('Die Krebserkrankung der Byzantinischen Kaiserin Theodora (ein Beitrag zur Geschichte der Syphilis).', 'de', False, None, False, 'de'),
    ('Recherches expérimentales sur les ligatures des nerfs.', 'fr', False, None, False, 'fr'),
    ('Professor J. du Toit', 'af', False, None, False, 'en'),  # name particle alone is no evidence
    ("'n Ondersoek na die voorkoms van tuberkulose by kinders", 'af', False, None, False, 'af'),
    ('Relatori e Moderatori 28° Congresso Nazionale AINR', 'it', False, None, False, 'it'),  # bar draw 1 miss, now kept
    ('A Magyar Sebkezelő Társaság XXV. (jubileumi) kongresszusa', 'hu', False, None, False, 'hu'),  # bar draw 1 miss, now kept
    ('Biosimilar products are not bioidentical 生物仿制药品并不一定具有相同的生物学效应', 'zh', False, None, False, 'zh'),  # non-Latin run: left alone
    ('Contributi scientifici in memoria di Antonio Fusco.', 'it', False, None, False, 'it'),
    ('Nous ne voulons pas y penser', 'fr', False, None, False, 'fr'),
    ('Custo Direto do Tratamento do Acidente Vascular Cerebral Isquêmico na Perspectiva de um Hospital Público Terciário (Direct Cost of Treating Ischemic Stroke)', 'pt', False, None, False, 'pt'),
    ('Professor J. du Toit', 'af', False, None, False, 'en'),  # name particle alone is no evidence
    ('Evaluating the impact of the website campaign “A ti también te puede tocar” (“It could also be you”) to spread awareness', 'es', False, None, False, 'en'),
    ('Pancreatic neuroendocrine neoplasms — update of the diagnostic and therapeutic guidelines [Nowotwory neuroendokrynne trzustki]', 'pl', False, None, False, 'en'),
    ('Vitamin E and hepatitis E in type I diabetes', 'it', False, None, False, 'en'),
    ('The Erdős–Rényi model', 'hu', False, None, False, 'en'),
    ('Nova et Vetera.', 'fr', False, None, False, 'en'),  # BMJ column, English text
    # skips: the label stays
    ('Notes on the application of vitamin A in dermatology.', 'af', True, None, False, 'af'),  # a curation wins
    ('Notes on the application of vitamin A in dermatology.', 'af', False, None, True, 'af'),  # a PubMed record declares another language
    ('Notes on the application of vitamin A in dermatology.', 'af', False, [], False, 'af'),  # no PubMed record declares en
    ('Notes on the application of vitamin A in dermatology.', 'af', False, ['notesonvitamina'], False, 'af'),  # title is not PubMed's
    ('Ondansetron', 'en', False, None, False, 'en'),  # already en
    ('Ondansetron', None, False, None, False, None),  # no language: not decided here
    ('…', 'fr', False, None, False, 'fr'),  # no a-z key
]
