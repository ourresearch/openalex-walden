"""Tests for utils/grobid_client.py: the GROBID call the Preprint Fast Lane shares with Parse PDFs (oxjob #2747)."""
import os
import sys

import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils import grobid_client as G  # noqa: E402

PDF = {"source_pdf_id": "f1", "url": "https://arxiv.org/pdf/2612.00001", "native_id": "oai:arXiv.org:2612.00001",
       "native_id_namespace": "pmh"}


class Resp:
    def __init__(self, status, body=None, text=""):
        self.status_code, self.body, self.text = status, body, text

    def json(self):
        if self.body is None:
            raise ValueError("not json")
        return self.body


class Session:
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def post(self, url, json, headers, timeout):
        self.calls.append(json)
        a = self.answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return a


def run(*answers):
    s = Session(*answers)
    return G.parse_pdf(s, {}, PDF, sleep=lambda _: None), s


def test_success_row_keeps_our_link_and_id():
    row, s = run(Resp(200, {"id": "x1", "status": "success", "source_pdf_id": "f1", "s3_key": "k", "s3_path": "p",
                            "xml_content": "<TEI>...</TEI>"}))
    assert s.calls == [{"pdf_uuid": "f1", "url": PDF["url"], "native_id": PDF["native_id"], "native_id_namespace": "pmh"}]
    assert row["status"] == "success" and row["id"] == "x1" and row["url"] == PDF["url"]
    assert row["native_id"] == PDF["native_id"] and row["error_message"] is None
    assert set(row) == set(G.COLUMNS) and G.is_terminal(row)


def test_busy_then_success_retries_once():
    row, s = run(Resp(503, text="busy"), Resp(200, {"id": "x2", "source_pdf_id": "f1", "xml_content": "<TEI/>"}))
    assert len(s.calls) == 2 and row["status"] == "success"


def test_busy_twice_is_transient():
    row, _ = run(Resp(503, text="busy"), Resp(504, text="gateway"))
    assert row["status"] == "failed" and row["error_message"].startswith("Retries exhausted")
    assert not G.is_terminal(row)


def test_permanent_failures_are_terminal_and_not_retried():
    for code in (400, 404, 413, 422):
        row, s = run(Resp(code, {"error": "nope"}))
        assert len(s.calls) == 1 and row["error_message"] == f"HTTP error {code}: nope" and G.is_terminal(row)
    row, _ = run(Resp(500, None, text="boom"))
    assert row["error_message"] == "HTTP error 500: boom" and not G.is_terminal(row)


def test_connection_error_is_transient():
    row, s = run(requests.exceptions.ConnectionError("refused"), requests.exceptions.ConnectionError("refused"))
    assert len(s.calls) == 2 and row["error_message"].startswith("Retries exhausted")
    assert "Connection error" in row["error_message"] and not G.is_terminal(row)


def test_terminal_rule_matches_parse_pdfs():
    # Parse PDFs' IS_TERMINAL: status LIKE 'success%' OR error_message RLIKE '^HTTP error:? ?(400|404|413|422)\b'
    t = lambda status, err: G.is_terminal({"status": status, "error_message": err})  # noqa: E731
    assert t("success_invalid_xml", None) and t("failed", "HTTP error: 404") and t("failed", "HTTP error 422: x")
    assert not t("failed", "HTTP error 4220") and not t("failed", "HTTP error 503: x") and not t(None, None)
