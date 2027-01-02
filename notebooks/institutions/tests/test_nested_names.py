"""nested_name (oxjob #2595): run with `python -m pytest notebooks/institutions/tests` from the repo root."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "notebooks" / "institutions")]

from affiliation_nested_names import NESTED_KEEP, NESTED_PAIRS, _clauses, nested_name, region_label  # noqa: E402
from utils.affiliation_matcher.nightly import _folded  # noqa: E402

SBU, SBMU = 48379061, 58048189
UNAV, UPNA = 88155538, 175051016
HSH, TIHO, MHH = 140025399, 189991, 34809795
HAMA, HUSM = 13491362, 3123035732
SHIRAZ, SUMS = 166459259, 194604659
TTU, TTUHSC = 12315562, 926076166
TUNIS, MANAR = 108714496, 63596082
CUG, CUGB = 3124059619, 3125743391
USI, SUPSI = 57201433, 15196421
URMIA, UMSU = 38476204, 4391767979
NUS, UM, TAYLORS = 165932596, 33849332, 4210143550
UMN_SYS, UMN, UMN_DULUTH, MN_VA = 2800403580, 130238516, 4210115145, 4210117246
CHEM_INST, VU, FTMC, VGTU = 4405293329, 173212132, 4210087412, 167420956
ST_THOMAS_JP, SAPIENTIA, SAPIENZA = 4210167006, 43886, 861853513
UNION_U, UUNT, U_PRISTINA, U_PRISTINA_KM = 4210105304, 4210120853, 78768387, 4387155013
UISU, UINSU, USU = 4210096893, 4210137904, 254887060


@pytest.mark.parametrize("s, ids, want", [
    # the outer one named, the inner one nowhere else: inner dropped
    ("Neuroscience Research Center, Shahid Beheshti University of Medical Sciences, Tehran, Iran", [SBU, SBMU], [SBMU]),
    ("Dept X, Shahid Beheshti Univ Med Sci, Tehran", [SBMU, 5, SBU], [SBMU, 5]),             # order of the rest kept
    ("Taleghani Hospital, Shahid Beheshti University M.C., Tehran. x@sbmu.ac.ir", [SBU, SBMU], [SBMU]),
    ("دانشکده پیراپزشکی، دانشگاه علوم پزشکی شهید بهشتی، تهران، ایران", [SBU, SBMU], [SBMU]),
    ("Institute of Smart Cities (ISC), Public University of Navarra", [UNAV, UPNA], [UPNA]),
    ("INAMAT2, Universidad Pública de Navarra (UPNA), Pamplona", [UNAV, UPNA, 4405254159], [UPNA, 4405254159]),
    ("Klinik für Pferde der Tierärztlichen Hochschule Hannover", [HSH, TIHO], [TIHO]),
    ("Physiologisches Institut , Tierarztliche , Hochschule , Hannover , Germany", [HSH, TIHO], [TIHO]),
    ("Frauenklinik der Medizinischen Hochschule Hannover", [HSH, MHH], [MHH]),
    ("Department of Pediatrics, Hamamatsu University School of Medicine, Hamamatsu, Japan", [HAMA, HUSM], [HUSM]),
    ("Neonatal Research Center, Shiraz University of Medical Science, Shiraz, Iran", [SHIRAZ, SUMS], [SUMS]),
    ("Department of Surgery, Texas Tech University Health Sciences Center, Lubbock, TX", [TTU, TTUHSC], [TTUHSC]),
    ("Faculty of Medicine of Tunis, University of Tunis El Manar, Tunisia", [TUNIS, MANAR], [MANAR]),
    ("Faculty of Medicine of Tunis, El-Manar Tunis University, Tunis", [TUNIS, MANAR], [MANAR]),
    ("School of Gemology, China University of Geosciences (Beijing), Beijing 100083", [CUG, CUGB], [CUGB]),
    ("Dipartimento Tecnologie Innovative, Scuola Universitaria Professionale della Svizzera Italiana, Lugano", [USI, SUPSI], [SUPSI]),
    ("Department of Anatomy, Urmia University of Medical Sciences, Urmia, Iran", [URMIA, UMSU], [UMSU]),
    # the inner one named on its own too: both kept
    ("Faculty of Life Sciences, Shahid Beheshti University; Research Institute, Shahid Beheshti University of Medical Sciences",
     [SBU, SBMU], [SBU, SBMU]),
    ("Univ. Publica de Navarra, Pamplona, Spain, Univ. de Navarra, Pamplona, Spain", [UNAV, UPNA], [UNAV, UPNA]),
    ("Preventive Medicine, University Clinic of Navarra; Department of Health Sciences, Public University of Navarra",
     [UNAV, UPNA], [UNAV, UPNA]),
    ("Faculty III, Hochschule Hannover; Hannover Medical School", [HSH, MHH], [HSH, MHH]),
    ("Texas Tech University, Lubbock; Texas Tech University Health Sciences Center, Lubbock", [TTU, TTUHSC], [TTU, TTUHSC]),
    ("Dalle Molle Institute for Artificial Intelligence (IDSIA, USI - SUPSI), Lugano", [USI, SUPSI], [USI, SUPSI]),
    ("Faculty of Veterinary Medicine, Urmia University; Urmia University of Medical Sciences", [URMIA, UMSU], [URMIA, UMSU]),
    ("Medicinal Chemistry Center, Shiraz University of Medical Sciences; Department of Chemistry, Shiraz University",
     [SHIRAZ, SUMS], [SHIRAZ, SUMS]),
    # nested2 (5 Dec 2026): punctuation splits the folded outer name from a separate inner one (NESTED_KEEP): both kept
    ("LPMS-ENIT Université Tunis El Manar/Université de Tunis  BP 37 Le Belvédère 1002 Tunis Tunisia", [TUNIS, MANAR],
     [TUNIS, MANAR]),
    ("Laboratory of Human Genetics, Faculty of Sciences Tunis El Manar, University of Tunis, Tunisia", [TUNIS, MANAR],
     [TUNIS, MANAR]),
    ("ENIT-Université de Tunis el Manar, Université de Tunis, Boite Postal 37, le belvédère, 1002, Tunis", [TUNIS, MANAR],
     [TUNIS, MANAR]),
    ("El Manar, Tunis, Universite de Tunis, Faculte des Sciences de Tunis, Tunisie", [TUNIS, MANAR], [TUNIS, MANAR]),
    ("Tunis El Manar, University Tunis, Tunisia", [TUNIS, MANAR], [TUNIS, MANAR]),
    ("School of Environmental Studies, China University of GeoSciences, Beijing, Wuhan, China", [CUG, CUGB], [CUG, CUGB]),
    ("State Key Lab of Geological Processes, China University of Geosciences, Beijing and Wuhan, China", [CUG, CUGB],
     [CUG, CUGB]),
    ("4. School of Geography, China University of Geosciences (Beijing), Wuhan", [CUG, CUGB], [CUG, CUGB]),
    ("1China University of Geosciences, Beijing-Wuhan, People's Republic of China", [CUG, CUGB], [CUG, CUGB]),
    ("U. della Svizzera Italiana & SUPSI", [USI, SUPSI], [USI, SUPSI]),
    # ... and the common forms that NESTED_KEEP must leave alone: inner dropped
    ("Faculty of Medicine, Tunis University of Tunis El Manar, Rue Djebel Lakhdar, Tunis", [TUNIS, MANAR], [MANAR]),
    ("Tunis El Manar University, Tunis, Tunisia", [TUNIS, MANAR], [MANAR]),
    ("Physics Department, Sciences Faculty of Tunis, University of Tunis El, Manar 2092, Tunis", [TUNIS, MANAR], [MANAR]),
    ("Faculty of Medicine of Tunis, University of Tunis, El Manar, Tunisia", [TUNIS, MANAR], [MANAR]),
    ("Faculty of Medicine of Tunis, El Manar University of Tunis, Tunis, Tunisia", [TUNIS, MANAR], [MANAR]),
    ("Institute of Geomechanics, China University of Geosciences, Beijing 100083, China", [CUG, CUGB], [CUGB]),
    # nested2: "University of Medicine Sciences" names the medical university: inner dropped
    ("Ophthalmic Research Center, Shahid Beheshti University of Medicine Sciences, Tehran, Iran", [SBU, SBMU], [SBMU]),
    ("Department of Psychiatry, School of Medicine, Shiraz University of Medicine Sciences, Shiraz", [SHIRAZ, SUMS], [SUMS]),
    # USI's alias printed as SUPSI's gloss keeps both: the fold can't tell "(SUPSI)" from "; SUPSI", a second name
    ("Institute of Digital Technologies (MeDiTech), University of Southern Switzerland (SUPSI), Viganello", [USI, SUPSI],
     [USI, SUPSI]),
    ("Faculty of Informatics, University of Southern Switzerland; SUPSI, Manno", [USI, SUPSI], [USI, SUPSI]),
    # oxjob #3013: NUS's ROR alias "University of Malaya" is UM's name; NUS dropped unless the string names Singapore
    ("Department of Decision Science, Faculty of Business and Economics, University of Malaya, Malaysia", [NUS, UM], [UM]),
    ("Department of Operations and Management Information Systems, University of Malaya, Malaysia", [UM, NUS, TAYLORS],
     [UM, TAYLORS]),
    ("Department of Parasitology Faculty of Medicine University of Malaya", [UM, NUS], [UM]),
    ("University of Malaya (UM), University of Malaya, Faculty of Economics & Admin, Kuala Lumpur, 50603", [UM, NUS], [UM]),
    ("Universiti Malaya, 50603 Kuala Lumpur", [NUS, UM], [UM]),
    ("Department of Social and Preventive Medicine , Faculty of Medicine , University , of Malaya", [UM, NUS], [UM]),
    ("Univ Malaya", [UM, NUS], [UM]),
    ("U. of Malaya", [UM, NUS], [UM]),
    ("Universidad de Malaya", [UM, NUS], [UM]),
    ("Unviersity of Malaya", [UM, NUS], [UM]),
    ("马来亚大学", [UM, NUS], [UM]),
    ("Department of Geology, University of Malaya, Singapore", [UM, NUS], [UM, NUS]),
    ("Y. L. Lee is Lecturer in Geography at the University of Malaya in Singapore", [UM, NUS], [UM, NUS]),
    ("Faculty of Medicine, University of Malaya; Yong Loo Lin School of Medicine", [UM, NUS], [UM, NUS]),
    ("Clinical professor at Duke-NUS Medical School and at the Faculty of Medicine at the Universiti Malaya", [UM, NUS],
     [UM, NUS]),
    ("formerly: First Raffles Professor of Zoology in the University of Malaya, 1950-60", [UM, NUS], [UM, NUS]),
    ("Faculty of Engineering, University of Malaya", [NUS], [NUS]),
    ("Faculty of Engineering, UM, Kuala Lumpur", [UM, NUS], [UM, NUS]),               # UM by no listed name
    # oxjob #3083: the University of Minnesota System (the campus's ROR parent, a super-system) beside the campus on a
    # string that names only the campus: System dropped
    ("Department of Civil Engineering and Humphrey Institute of Public Affairs, University of Minnesota, 500 Pillsbury "
     "Drive SE, Minneapolis, MN 55455", [UMN, UMN_SYS], [UMN]),
    ("Department of Microbiology, University of Minnesota, Minneapolis, Minnesota", [UMN_SYS, UMN], [UMN]),
    ("Department of Industrial and Systems Engineering, University of Minnesota, Minneapolis, MN 55455", [UMN, UMN_SYS],
     [UMN]),
    ("Department of Medicine, VA Health Care System, and Department of Medicine, University of Minnesota, Minneapolis",
     [UMN, UMN_SYS, MN_VA], [UMN, MN_VA]),
    ("Minnesota U", [UMN, UMN_SYS], [UMN]),
    ("Gretchen M. Zunkel is an Assistant Professor at the University of Minnesota's School of Nursing", [UMN, UMN_SYS], [UMN]),
    ("Psychologue, professeure de marketing à l'université du Minnesota", [UMN, UMN_SYS], [UMN]),
    ("Department of Biomedical Engineering, University of MinnesotaMinneapolis, MN, USA", [UMN, UMN_SYS], [UMN]),
    ("4Univ of Minnesota, Minneapolis, MN", [UMN, UMN_SYS], [UMN]),
    ("Asst. Prof., Mathematics and Mechanics, Univ. of Minn., Minneapolis, Minn", [UMN, UMN_SYS], [UMN]),
    ("Department of Horticultural Science, University of Minne- sota, St. Paul", [UMN, UMN_SYS], [UMN]),
    ("Research Scholar , Uni- versity of Minnesota", [UMN, UMN_SYS], [UMN]),
    ("Dipartimento di Psichiatria, Università del Minnesota, Minneapolis", [UMN, UMN_SYS], [UMN]),
    ("Университет Миннесоты, Сент-Пол, США", [UMN, UMN_SYS], [UMN]),
    ("Pediatrics, Univ of MN, MN, USA", [UMN, UMN_SYS], [UMN]),
    ("Department of Chemistry, University of Minnesota Duluth", [UMN, UMN_SYS, UMN_DULUTH], [UMN, UMN_DULUTH]),
    # ... but a string that names the System keeps both
    ("Department of Laboratory Medicine and Pathology, University of Minnesota System, Minneapolis, Minnesota, USA",
     [UMN, UMN_SYS], [UMN, UMN_SYS]),
    ("Univ Minnesota, University of Minnesota System, University of Minnesota Twin Cities, Dept Pediat", [UMN, UMN_SYS],
     [UMN, UMN_SYS]),
    ("Regents of the University of Minnesota, Minneapolis", [UMN, UMN_SYS], [UMN, UMN_SYS]),
    ("Office of the President, University of Minnesota's system office", [UMN, UMN_SYS], [UMN, UMN_SYS]),
    ("UMN System, Minneapolis", [UMN, UMN_SYS], [UMN, UMN_SYS]),
    ("Institute on Community Integration, University of Minnesota (System)", [UMN, UMN_SYS], [UMN, UMN_SYS]),
    ("University of Minnesota system", [UMN_SYS], [UMN_SYS]),                          # the System alone: untouched
    ("Department of Chemistry, University of Minnesota", [UMN_SYS], [UMN_SYS]),       # campus not chosen: untouched
    # oxjob #3758: Chemijos institutas (the Academy of Sciences' Institute of Chemistry, ROR label "Institute of
    # Chemistry", lineage to FTMC) beside Vilnius University on a string that names VU's own Institute of Chemistry:
    # the institute dropped
    ("Institute of Chemistry, Vilnius University, Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    ("Institute of Chemistry, Vilnius University, Naugarduko 24, LT-03225 Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    ("Department of Physical Chemistry, Faculty of Chemistry and Geosciences, Institute of Chemistry, Vilnius University, "
     "Naugarduko 24, LT-03225 Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    ("NanoTechnas—Center of Nanotechnology and Materials Science, Institute of Chemistry, Faculty of Chemistry and "
     "Geosciences, Vilnius University (VU), Naugarduko Str. 24, LT-03225 Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    ("Vilniaus universitetas, Chemijos institutas", [VU, CHEM_INST], [VU]),
    ("CHEMIJOS INSTITUTAS, VILNIAUS UNIVERSITETAS", [VU, CHEM_INST], [VU]),
    ("Institute of Chemistry, Vilnius University, Saulėtekio al. 3, LT-10257 Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    ("Department of Chemistry and Bioengineering, Vilnius Gediminas Technical University, Vilnius, Lithuania; Department "
     "of Polymer Chemistry, Institute of Chemistry, Vilnius University", [VGTU, VU, CHEM_INST], [VGTU, VU]),
    ("Faculty of Chemistry and Geosciences, Institute of Chemistry, Vilnius, Lithuania", [VU, CHEM_INST], [VU]),
    # ... but a string that also names the Academy's institute (its street, the Academy, its old postcodes) or FTMC
    # keeps both
    ("Faculty of Chemistry, Vilnius University, Naugarduko 24, LT-2006 Vilnius, Lithuania; Institute of Chemistry, "
     "Department of Catalysis, A. Goštauto 9, LT-2600 Vilnius, Lithuania", [VU, CHEM_INST], [VU, CHEM_INST]),
    ("Department of Organic Chemistry, Vilnius University, Naugarduko 24, LT-03225 Vilnius, Lithuania, and Institute "
     "of Chemistry, Goštauto 9, LT-01108 Vilnius, Lithuania", [VU, CHEM_INST], [VU, CHEM_INST]),
    ("Vilnius University; Institute of Chemistry, Go’stauto 9, Vilnius", [VU, CHEM_INST], [VU, CHEM_INST]),
    ("Vilnius University; Institute of Chemistry, Goshtauto str. 9, Vilnius", [VU, CHEM_INST], [VU, CHEM_INST]),
    ("Vilnius University; Institute of Chemistry, Lithuanian Academy of Sciences, Vilnius", [VU, CHEM_INST],
     [VU, CHEM_INST]),
    ("Vilnius State University; Institute of Chemistry, 2600 Vilnius, Lithuania", [VU, CHEM_INST], [VU, CHEM_INST]),
    ("Center for Physical Sciences and Technology (FTMC), Sauletekio Av. 3, LT-10257 Vilnius, Lithuania; Institute of "
     "Chemistry, Faculty of Chemistry and Geosciences, Vilnius University", [FTMC, VU, CHEM_INST], [FTMC, VU, CHEM_INST]),
    ("Institute of Chemistry, Vilnius, Lithuania", [CHEM_INST, FTMC], [CHEM_INST, FTMC]),   # VU not chosen: untouched
    # oxjob #3936: St. Thomas University (Japan)'s ROR alias "Sapientia University" is the Romanian Sapientia's name;
    # St. Thomas dropped unless the string names Japan or one of its own names or places
    ("Faculty of Technical and Human Science, Sapientia University, Tirgu-Mures", [ST_THOMAS_JP, SAPIENTIA], [SAPIENTIA]),
    ("Department of Electrical Engineering, Faculty of Technical and Human Sciences, Sapientia University, Tg. Mureş",
     [SAPIENTIA, ST_THOMAS_JP], [SAPIENTIA]),
    ("Lehrstuhl für Angewandte Sprachwissenschaft Sapientia Universität, Fakultät für Technische- und "
     "Geisteswissenschaften", [SAPIENTIA, ST_THOMAS_JP], [SAPIENTIA]),
    ("Domokos BÍRÓ, PhD. Phys. Associate Professor, Sapientia University, Department of Electrical Engineering,",
     [SAPIENTIA, ST_THOMAS_JP], [SAPIENTIA]),
    ("Department of Environmental Sciences , Sapientia University ,", [SAPIENTIA, ST_THOMAS_JP], [SAPIENTIA]),
    ("Sapientia University, Department of Horticulture, 2 Sighișoarei Road, RO-540485, Târgu Mureș",
     [SAPIENZA, SAPIENTIA, ST_THOMAS_JP], [SAPIENZA, SAPIENTIA]),
    ("SAPIENTIA University, The Faculty of Technical Science and Humanities - Târgu Mureş", [ST_THOMAS_JP, SAPIENTIA],
     [SAPIENTIA]),
    # ... but a string that names Japan or St. Thomas's own names or places keeps both
    ("Laboratory of Health Science, Sapientia University, Amagasaki, Hyogo 661-8530, Japan", [ST_THOMAS_JP, SAPIENTIA],
     [ST_THOMAS_JP, SAPIENTIA]),
    ("Sapientia University, Osaka", [ST_THOMAS_JP, SAPIENTIA], [ST_THOMAS_JP, SAPIENTIA]),
    ("Sapientia University (St. Thomas University), Amagasaki", [ST_THOMAS_JP, SAPIENTIA], [ST_THOMAS_JP, SAPIENTIA]),
    ("Eichi University (Sapientia University)", [ST_THOMAS_JP, SAPIENTIA], [ST_THOMAS_JP, SAPIENTIA]),
    ("聖トマス大学 (Sapientia University)", [ST_THOMAS_JP, SAPIENTIA], [ST_THOMAS_JP, SAPIENTIA]),
    ("Hizuru Miki is an Associate Professor at Sapientia University, JPN", [ST_THOMAS_JP, SAPIENTIA],
     [ST_THOMAS_JP, SAPIENTIA]),
    ("Faculty of Technical and Human Sciences, Sapientia University", [ST_THOMAS_JP], [ST_THOMAS_JP]),  # alone: untouched
    ("Eichi University, Amagasaki, Japan", [ST_THOMAS_JP], [ST_THOMAS_JP]),
    # oxjob #4094: Univerzitet Union Nikola Tesla's strings say "Union University"; Union University (union.edu.rs)
    # dropped unless the string names it or its own faculties outside UUNT's name
    ("University Union Nikola Tesla, Faculty of Informatics and Computer Science, Cara Dušana 62-64, 11158 Belgrade",
     [UNION_U, UUNT], [UUNT]),
    ("Univerzitet 'Union - Nikola Tesla', Fakultet za graditeljski menadžment - FGM, Beograd, Srbija", [UNION_U, UUNT],
     [UUNT]),
    ("Union University -Nikola Tesla Faculty of Sports Belgrade (Serbia", [UUNT, UNION_U], [UUNT]),
    ("Faculty of Civil Construction Management, Nikola Tesla – Union University, Belgrade, Republic of Serbia",
     [UNION_U, UUNT], [UUNT]),
    ("Faculty of Sport Nikola Tesla, Union University Belgrade, Belgrade, Serbia", [UNION_U, UUNT], [UUNT]),
    ("School of Engineering Management , Vojvoda Mišić boulevard 43, Belgrade, University Union , Nikola Tesla , Serbia",
     [UNION_U, UUNT], [UUNT]),
    ("Union University »Nikola Tesla«, Faculty for Ecology and Environmental Protection,   Belgrade", [UNION_U, UUNT],
     [UUNT]),
    ("Faculty of Law, Security and Management \"Constantine the Great\" Nis; University Union – „Nikola Tesla\" Belgrade",
     [UNION_U, UUNT], [UUNT]),
    ("Faculty of Sport and Physical Education, University of Priština in Kosovska Mitrovica, Leposavić, Serbia; Faculty "
     "of Sport, University''Union-Nikola Tesla'', Belgrade, Serbia", [U_PRISTINA, UNION_U, UUNT, U_PRISTINA_KM],
     [U_PRISTINA, UUNT, U_PRISTINA_KM]),
    ("Faculty of Applied Sciences, Union University \"N. Tesla\", Niš", [UNION_U, UUNT], [UUNT]),
    ("Универзитет Унион Никола Тесла, Београд", [UNION_U, UUNT], [UUNT]),
    # ... but a string that names Union University or its own faculties outside UUNT's name keeps both
    ("Faculty of Law, Union University, Belgrade; Faculty of Management, Union University Nikola Tesla", [UNION_U, UUNT],
     [UNION_U, UUNT]),
    ("Računarski fakultet, Beograd; Univerzitet Union - Nikola Tesla", [UNION_U, UUNT], [UNION_U, UUNT]),
    ("Univerzitet Union, Pravni fakultet; Univerzitet Union Nikola Tesla, Beograd", [UNION_U, UUNT], [UNION_U, UUNT]),
    # strings that name no Nikola Tesla form: the chooser's answer stands (some are UUNT's faculties by a short name)
    ("Univerzitet Union, Računarski fakultet - RAF, Beograd, Srbija", [UNION_U, UUNT], [UNION_U, UUNT]),
    ("Faculty of Civil Construction Management, University UNION, Cara Dusana 62-64, 11000 Belgrade, Serbia",
     [UNION_U, UUNT], [UNION_U, UUNT]),
    ("Nikola Tesla Institute of Electrical Engineering, Belgrade; Union University", [UNION_U, UUNT], [UNION_U, UUNT]),
    ("University Union Nikola Tesla, Belgrade", [UNION_U], [UNION_U]),                       # alone: untouched
    # oxjob #4297: Universitas Islam Negeri Sumatera Utara (UINSU) differs from Universitas Islam Sumatera Utara (UISU)
    # by "Negeri" only; UISU dropped unless the string names it outside UINSU's names
    ("Faculty of Public Health, Universitas Islam Negeri Sumatera Utara, Indonesia", [UISU, UINSU], [UINSU]),
    ("FAKULTAS ILMU TARBIYAH DAN KEGURUAN, UNIVERSITAS ISLAM NEGERI SUMATERA UTARA", [UISU, UINSU], [UINSU]),
    ("Doctoral Programe School of Economics and Business , Universitas Sumatera Utara & Lecturer Universitas Islam "
     "Negeri Sumatera Utara ", [USU, UISU, UINSU], [USU, UINSU]),
    ("Universitas Islam NegeriSumatera Utara,Indonesia", [UISU, UINSU], [UINSU]),
    ("Program Studi Ilmu Kesehatan Masyarakat, Universitas Islam Negri Sumatra Utara1", [UISU, UINSU], [UINSU]),
    ("FAKULTAS EKONOMI DAN BISNIS ISLAM, UNIVERSITAS NEGERI ISLAM SUMATERA UTARA", [UINSU, UISU], [UINSU]),
    ("Faculty of Islamic Economics and Business, UIN Sumatera Utara, Medan, Indonesia", [UISU, UINSU], [UINSU]),
    ("Program Studi Ekonomi Islam FEBI UINSU, Medan", [UISU, UINSU], [UINSU]),
    ("Library Science, State Islamic University of North Sumatra", [UISU, UINSU], [UINSU]),
    ("Public Health Science, North Sumatra State Islamic University, Medan, Indonesia", [UISU, UINSU], [UINSU]),
    # ... but a string that names UISU outside UINSU's names keeps both
    ("Universitas Islam Sumatera Utara (UINSU)", [UISU, UINSU], [UISU, UINSU]),
    ("Islamic University of North Sumatera (UINSU), Medan", [UISU, UINSU], [UISU, UINSU]),
    ("Universitas Islam Negeri Sumatera Utara; Fakultas Hukum, Universitas Islam Sumatera Utara", [UISU, UINSU],
     [UISU, UINSU]),
    # strings that name no UINSU form: the chooser's answer stands
    ("Program Studi Pendidikan Kewarganegaraan, Universitas Islam Sumatera Utara, Medan", [UISU, UINSU], [UISU, UINSU]),
    ("Faculty of Literature, Islamic University of North Sumatra, Medan 20217, Indonesia", [UISU, UINSU],
     [UISU, UINSU]),
    ("Universitas Islam Negeri Sumatera Utara", [UISU], [UISU]),                              # alone: untouched
    # the outer one named by no listed name: both kept (the answer before this rule)
    ("Department of Oncology, Shahid Beheshti University", [SBU, SBMU], [SBU, SBMU]),
    ("School of Earth Sciences, China University of Geosciences, Ministry of Education, Beijing 100083", [CUG, CUGB], [CUG, CUGB]),
    ("Faculté des Sciences de Tunis, Campus universitaire, 2092, Tunisia", [TUNIS, MANAR], [TUNIS, MANAR]),
    # only one of a pair chosen, or none: untouched
    ("Shahid Beheshti University of Medical Sciences", [SBU], [SBU]),
    ("Shahid Beheshti University of Medical Sciences", [SBMU], [SBMU]),
    ("Public University of Navarra", [UPNA, 123], [UPNA, 123]),
    (None, [SBU, SBMU], [SBU, SBMU]),
    ("", [], []),
    ("Shahid Beheshti University of Medical Sciences", ["48379061", "58048189"], ["58048189"]),        # string ids
])
def test_nested_name(s, ids, want):
    assert nested_name(s, ids) == want


def test_pairs_well_formed():
    seen = set()
    for inner, outer, outer_re, inner_re in NESTED_PAIRS:
        assert inner != outer and (inner, outer) not in seen
        seen.add((inner, outer))
        for s in ("", "University", "Department of Chemistry", "Hannover", "Tehran, Iran", "Beijing", "Malaysia",
                  "Kuala Lumpur", "Minneapolis, MN 55455", "Minnesota State University, Mankato"):
            assert not re.search(outer_re, _folded(s)), (inner, outer, s)


def test_clauses():
    assert _clauses("Tunis El Manar, University of Tunis; x/y (Beijing) , Wuhan.") == \
        "tunis el manar , university of tunis , x , y beijing , wuhan"
    assert _clauses("") == ""


def test_keep_pairs_listed():
    assert set(NESTED_KEEP) <= {(inner, outer) for inner, outer, _, _ in NESTED_PAIRS}


CAM, UPM, H12O, UAM = 4210139293, 88060688, 4210096227, 63634437


@pytest.mark.parametrize("s, ids, want", [
    # oxjob #4571 (ZD 31996): "Community of Madrid" only as the region of an address: the regional government dropped
    ("Universidad Politécnica de Madrid, Community of Madrid, Spain", [CAM, UPM], [UPM]),
    ("Hospital Universitario 12 de Octubre, Madrid, Community of Madrid, Spain;", [H12O, CAM], [H12O]),
    ("Departamento de Física Teórica, Universidad Autónoma de Madrid, 20849 Madrid, Community of Madrid, Spain", [UAM, CAM], [UAM]),
    ("Department of Neurology, University Hospital12 de Octubre, Avenida de Córdoba 41, Community of Madrid 28026, Spain",
     [H12O, CAM], [H12O]),
    ("Chemistry, CSIC, C/Marie Curie 2, Madrid, Community of Madrid, 28006, Spain", [5, CAM], [5]),
    ("Compass Lexecon, Madrid, Community of Madrid, Spain", [CAM], []),
    ("Infectious Disease Department; Hospital Ramón y Cajal; Community of Madrid; Madrid Spain", [7, CAM], [7]),
    ("ITEFI, Agencia Estatal Consejo Superior de Investigaciones Cientificas, Madrid, Community of Madrid, 28006, Spain",
     [5, 6, CAM], [5, 6]),
    # a government body named, or the region as the first clause or inside a longer name: kept (the answer before)
    ("Community of Madrid", [CAM], [CAM]),
    ("Community of Madrid, Spain", [CAM], [CAM]),
    ("Epidemiology Unit, Regional Ministry of Health, Community of Madrid, Madrid, Spain", [CAM, 9], [CAM, 9]),
    ("Meco Health Centre, Community of Madrid Health Service (SERMAS), 28880 Madrid, Spain", [9, CAM], [9, CAM]),
    ("Histocompatibility, Blood Center of the Community of Madrid, Madrid, Spain", [CAM], [CAM]),
    ("Emergency Medical Service of the Community of Madrid (SUMMA112), Madrid, Spain", [CAM], [CAM]),
    ("Subdirección General de Prevención y Promoción de la Salud, Consejería de Sanidad, Autonomous Community of Madrid, "
     "C/López de Hoyos, 35, 28002 Madrid, Spain", [CAM], [CAM]),
    ("Paediatrician at Lavapies Health Centre, Community of Madrid, Ministry of Health, Madrid, Spain", [CAM, 9], [CAM, 9]),
    ("Vice-counselor of Public Health, Community of Madrid, Madrid, Spain", [CAM], [CAM]),
    ("Smokers Clinic, Community of Madrid, Spain", [CAM], [CAM]),
    ("Director of Social and Health Coordination, Community of Madrid, Madrid, Spain", [CAM], [CAM]),
    ("Surveillance Branch, Community of Madrid, Spain", [CAM], [CAM]),
    ("Sport Medical Center Madrid Community of Madrid Spain", [CAM], [CAM]),
    ("Surgery Madrid Community of Madrid Universidad Autonoma de Madrid Facultad de Medicina", [CAM, UAM], [CAM, UAM]),
    # the region printed but the government not chosen, or other ids only: untouched
    ("Universidad Politécnica de Madrid, Community of Madrid, Spain", [UPM], [UPM]),
    ("Universidad Politécnica de Madrid, Madrid, Spain", [UPM, CAM], [UPM, CAM]),
    (None, [CAM], [CAM]),
    ("Universidad Politécnica de Madrid, Community of Madrid, Spain", [str(CAM), str(UPM)], [str(UPM)]),  # string ids
])
def test_region_label(s, ids, want):
    assert region_label(s, ids) == want
    assert nested_name(s, ids) == want  # nested_name runs region_label first
