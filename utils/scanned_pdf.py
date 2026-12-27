"""Is a stored PDF that GROBID calls image-only (422 NO_BLOCKS) a whole, readable scan? (oxjob #3867)

GROBID gives the same answer for a real scan and for a text PDF whose stored bytes are damaged, so the file itself is
read: it has to end as a PDF (utils/pdf_end.py), not be binary decoded as text, and show ink on its first or last page.
Run as a script, this module renders the PDF on stdin and prints JSON. Each file gets its own process: PDFium is not
thread-safe, and a file that crashes or hangs it then costs that file, not the run."""
import json
import os
import subprocess
import sys

MIN_INK = 0.002  # share of a page's pixels darker than near-white; a blank page has none
RENDER_SECONDS = 90


def check(body):
    """(verdict, facts): 'scan' when the file can be linked, else what is wrong with it."""
    from utils.pdf_end import pdf_end
    if b"%PDF-" not in body[:1024]:
        return "not a pdf", {}
    end = pdf_end(body)[0]
    if end == "cut":
        return "cut", {}
    if end != "whole" or b"\xef\xbf\xbd" in body:  # a decoder replaces the bytes it can't read, or drops them and moves the end
        try:
            body.decode("utf-8")
            return "decoded as text", {}
        except UnicodeDecodeError:
            pass
    try:
        out = subprocess.run([sys.executable, os.path.abspath(__file__)], input=body, capture_output=True, timeout=RENDER_SECONDS,
                             env={**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)})
        facts = json.loads(out.stdout)
    except (subprocess.TimeoutExpired, ValueError):
        return "unreadable", {}
    return ("scan" if max(facts["ink_first"], facts["ink_last"]) >= MIN_INK else "blank"), facts


def render(body):
    import pypdfium2 as pdfium

    def ink(page):
        shades = page.render(scale=min(2.0, 420 / max(page.get_size()))).to_pil().convert("L").histogram()
        return round(sum(shades[:225]) / max(1, sum(shades)), 5)

    pdf = pdfium.PdfDocument(body)
    n = len(pdf)
    text = sum(len(pdf[i].get_textpage().get_text_range().strip()) for i in range(min(3, n)))
    first = ink(pdf[0])
    return {"pages": n, "text_chars": text, "ink_first": first, "ink_last": ink(pdf[n - 1]) if n > 1 else first}


if __name__ == "__main__":
    print(json.dumps(render(sys.stdin.buffer.read())))
