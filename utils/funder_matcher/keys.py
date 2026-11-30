"""Name keys for the funder matcher. They come from the resolver's own file (notebooks/funders/resolver/funder_name_key.py), so
the matcher, the resolver's SQL functions and the tests share one definition."""
import importlib.util
import os

_P = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "notebooks", "funders", "resolver", "funder_name_key.py"))
_spec = importlib.util.spec_from_file_location("funder_name_key_for_matcher", _P)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)

name_key = _m.funder_name_key
loose_key = _m.funder_loose_key
skeleton_key = _m.funder_skeleton_key
repair = _m.funder_repair


def order_key(loose):
    """Word order does not matter: the sorted distinct words of the loose key."""
    return " ".join(sorted(set(loose.split()))) if loose else ""


def keys(name):
    """The lookup keys of a printed name, strictest first: (kind, key)."""
    fixed = repair(name or "")
    lk = loose_key(fixed) or ""
    return [("name", name_key(fixed) or ""), ("loose", lk), ("order", order_key(lk)), ("skeleton", skeleton_key(name or "") or "")]


def is_acronym(name):
    """A bare acronym: one token of 2-10 letters (digits allowed after the first), mostly capitals ("NSF", "DFG", "NSERC", "JSPS")."""
    s = (name or "").strip().strip(".")
    if not 2 <= len(s) <= 10 or " " in s or not s[0].isalpha():
        return False
    letters = [ch for ch in s if ch.isalpha()]
    return bool(letters) and sum(ch.isupper() for ch in letters) >= max(2, len(letters) - 1)
