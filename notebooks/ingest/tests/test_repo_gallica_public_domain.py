"""oxjob #4085: a Gallica scan whose record says 'domaine public' / 'public domain' is an open, public-domain copy.

No Spark here: the rule's SQL expression is read out of both notebooks with ast (exactly what F.expr receives), and its
scope, values and place are held. The expression itself ran on the warehouse over every stored Gallica record (2 Jan 2027).
"""
import ast
import re
from pathlib import Path

INGEST = Path(__file__).resolve().parents[1]
REPO = (INGEST / "Repo.py").read_text()
BACKFILL = (INGEST / "RepoBackfill.py").read_text()


def _expr(src):
    for node in ast.walk(ast.parse(re.sub(r"^%.*$", "", src, flags=re.M))):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "GALLICA_PUBLIC_DOMAIN_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("GALLICA_PUBLIC_DOMAIN_EXPR not found")


def _opens(oai_identifier, rights):
    """A Python reading of the expression, from its own regex and value list."""
    e = _expr(REPO)
    id_re = re.search(r"RLIKE '([^']*)'", e).group(1)
    values = re.findall(r"'([^']*)'", re.search(r"IN \(([^)]*)\)", e).group(1))
    return bool(re.search(id_re, oai_identifier.lower())) and bool(rights) and all(
        v is not None and v.strip().lower() in values for v in rights)


PD = ["domaine public", "public domain"]
BOOK = "oai:bnf.fr:gallica/ark:/12148/bpt6k56887380"


def test_both_notebooks_hold_the_same_expression():
    assert _expr(REPO) == _expr(BACKFILL)
    assert "\\" not in _expr(REPO)  # no escaping for Spark's string-literal setting to read differently


def test_public_domain_scans_open():
    assert _opens(BOOK, PD)
    assert _opens("oai:bnf.fr:gallica/ark:/12148/bd6t5358752n", PD)
    assert _opens("oai:bnf.fr:gallica/ark:/12148/btv1b53032513g", ["Domaine public "])


def test_everything_else_keeps_what_it_has():
    assert not _opens("oai:bnf.fr:gallica/ark:/12148/bc6p06xj2qk", PD)  # a born-digital report
    assert not _opens("oai:bnf.fr:gallica/ark:/12148/cb327957551/date", PD)  # a periodical's title record
    assert not _opens("oai:deepblue.lib.umich.edu:2027.42/1", PD)
    assert not _opens(BOOK, ["conditions spécifiques d'utilisation - microformes et reprints", "restricted use"])
    assert not _opens(BOOK, ["Conditions spécifiques d'utilisation (sous convention X).", "domaine public", "public domain"])
    assert not _opens(BOOK, [])
    assert not _opens(BOOK, None)
    assert not _opens(BOOK, ["domaine public", None])


def test_applied_once_in_each_notebook():
    assert REPO.count("GALLICA_PUBLIC_DOMAIN_EXPR.format(") == 1
    # before _license_prior, which is_oa reads
    assert REPO.index("GALLICA_PUBLIC_DOMAIN_EXPR.format(") < REPO.index('.withColumn("_license_prior"')
    assert BACKFILL.count("GALLICA_PUBLIC_DOMAIN_EXPR.format(") == 1
    # after the dedupe, and out of its content hash, so no record switches to another copy (#1800)
    assert BACKFILL.index('"_idc", "_gallica_pd")]') < BACKFILL.index('when(col("_gallica_pd"), lit("public-domain"))')
    assert '.drop("_gallica_pd")' in BACKFILL
