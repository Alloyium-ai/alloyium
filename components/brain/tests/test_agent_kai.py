from __future__ import annotations

import hashlib
import json
from typing import Any

from brain_notepad import agent_kai


class FakeResponse:
    def __init__(self, payload: dict[str, Any]):
        self._payload = payload

    def json(self) -> dict[str, Any]:
        return self._payload

    def raise_for_status(self) -> None:
        return None


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def test_brain_upsert_page_verifies_server_digest(monkeypatch):
    body = "# Digest\n\nVerified"
    digest = _sha256(body)

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        return FakeResponse(
            {
                "page": {
                    "source_id": json["source_id"],
                    "slug": json["slug"],
                    "body_sha256": digest,
                },
                "links_created": 0,
                "links_removed": 0,
                "unresolved": [],
            }
        )

    monkeypatch.setenv("BRAIN_NOTEPAD_URL", "http://brain.test")
    monkeypatch.setattr(agent_kai.requests, "request", fake_request)

    result = json.loads(agent_kai.brain_upsert_page("notes/digest", body))

    assert result["client_verification"] == {
        "algorithm": "sha256",
        "local_body_sha256": digest,
        "server_body_sha256": digest,
        "server_digest_field": "page.body_sha256",
        "verified": True,
        "fallback": None,
    }


def test_brain_upsert_page_falls_back_to_response_body_when_digest_missing(monkeypatch):
    body = "# Legacy\n\nNo digest fields"
    digest = _sha256(body)

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        return FakeResponse({"page": {"source_id": "default", "slug": "notes/legacy", "body": json["body"]}})

    monkeypatch.setattr(agent_kai.requests, "request", fake_request)

    result = json.loads(agent_kai.brain_upsert_page("notes/legacy", body))

    assert result["client_verification"]["server_body_sha256"] == digest
    assert result["client_verification"]["server_digest_field"] == "page.body"
    assert result["client_verification"]["verified"] is True
    assert result["client_verification"]["fallback"] == "response_page_body"


def test_brain_upsert_page_verifies_etag_digest(monkeypatch):
    body = "# ETag\n\nDigest only in ETag"
    digest = _sha256(body)

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        return FakeResponse({"body_etag": f'"sha256:{digest}"', "page": {"source_id": "default", "slug": "notes/etag"}})

    monkeypatch.setattr(agent_kai.requests, "request", fake_request)

    result = json.loads(agent_kai.brain_upsert_page("notes/etag", body))

    assert result["client_verification"]["server_body_sha256"] == digest
    assert result["client_verification"]["server_digest_field"] == "body_etag"
    assert result["client_verification"]["verified"] is True


def test_brain_upsert_page_reports_digest_mismatch(monkeypatch):
    body = "# Digest\n\nExpected"
    wrong_digest = _sha256("different body")

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        return FakeResponse({"page": {"source_id": "default", "slug": "notes/mismatch", "sha256": wrong_digest}})

    monkeypatch.setattr(agent_kai.requests, "request", fake_request)

    result = json.loads(agent_kai.brain_upsert_page("notes/mismatch", body))

    assert result["client_verification"]["local_body_sha256"] == _sha256(body)
    assert result["client_verification"]["server_body_sha256"] == wrong_digest
    assert result["client_verification"]["server_digest_field"] == "page.sha256"
    assert result["client_verification"]["verified"] is False
