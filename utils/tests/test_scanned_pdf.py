"""utils/scanned_pdf.py: a whole scan passes; the same scan damaged, a blank page and a web page don't (oxjob #3867)."""
import io
import os
import sys

import pytest

pytest.importorskip("pypdfium2")
Image = pytest.importorskip("PIL.Image")
ImageDraw = pytest.importorskip("PIL.ImageDraw")
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from utils.scanned_pdf import check  # noqa: E402


def pdf(image):
    b = io.BytesIO()
    image.save(b, "PDF")
    return b.getvalue()


def scan():
    im = Image.effect_noise((850, 1100), 60).convert("L")
    d = ImageDraw.Draw(im)
    for y in range(80, 1000, 40):
        d.rectangle((90, y, 760, y + 14), fill=10)
    return pdf(im)


def test_verdicts():
    whole = scan()
    assert check(whole)[0] == "scan"
    assert check(whole[:len(whole) // 2])[0] == "cut"
    for how in ("replace", "ignore"):
        assert check(whole.decode("utf-8", how).encode())[0] in ("cut", "decoded as text")
    assert check(pdf(Image.new("L", (850, 1100), 255)))[0] == "blank"
    assert check(b"<!DOCTYPE html><html>no</html>")[0] == "not a pdf"
    assert check(b"%PDF-1.4\n%\xff\xfe\nnothing\nstartxref\n0\n%%EOF")[0] == "unreadable"
