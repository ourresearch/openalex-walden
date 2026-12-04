"""nested_name (oxjob #2595): run with `python -m pytest notebooks/institutions/tests` from the repo root."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "notebooks" / "institutions")]

from affiliation_nested_names import NESTED_PAIRS, nested_name  # noqa: E402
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
        for s in ("", "University", "Department of Chemistry", "Hannover", "Tehran, Iran", "Beijing"):
            assert not re.search(outer_re, _folded(s)), (inner, outer, s)
