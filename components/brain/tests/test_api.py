import hashlib

from fastapi.testclient import TestClient

from brain_notepad.api import create_app


def _body_metadata(body: str) -> dict[str, object]:
    body_bytes = body.encode("utf-8")
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    return {
        "body_sha256": body_sha256,
        "body_etag": f'"sha256:{body_sha256}"',
        "body_bytes": len(body_bytes),
    }


def test_raw_markdown_endpoint_and_source_sync(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)

    original_body = "# Raw API\n\nOriginal"
    response = client.post(
        "/api/pages",
        json={
            "source_id": "default",
            "slug": "notes/raw-api",
            "title": "Raw API",
            "type": "note",
            "body": original_body,
        },
    )
    assert response.status_code == 200
    original_metadata = _body_metadata(original_body)
    assert response.json()["body_sha256"] == original_metadata["body_sha256"]

    raw = client.get("/md/default/notes/raw-api")
    assert raw.status_code == 200
    assert raw.text == original_body
    assert raw.headers["etag"] == original_metadata["body_etag"]
    assert raw.headers["x-body-sha256"] == original_metadata["body_sha256"]
    assert raw.headers["x-body-bytes"] == str(original_metadata["body_bytes"])

    path = tmp_path / "md" / "default" / "notes" / "raw-api.md"
    edited_body = "# Raw API\n\nEdited"
    path.write_text(edited_body, encoding="utf-8")

    sync = client.post("/api/sources/default/sync")
    assert sync.status_code == 200
    assert sync.json()["indexed"] == 1

    page = client.get("/api/pages/default/notes/raw-api")
    assert page.status_code == 200
    payload = page.json()
    edited_metadata = _body_metadata(edited_body)
    assert payload["body"] == edited_body
    assert payload["body_sha256"] == edited_metadata["body_sha256"]
    assert payload["body_etag"] == edited_metadata["body_etag"]
    assert payload["body_bytes"] == edited_metadata["body_bytes"]
    assert payload["body_sha256"] != original_metadata["body_sha256"]


def test_page_post_digest_and_include_body_false(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)
    body = "# Digest\n\nVerify this body."
    metadata = _body_metadata(body)

    response = client.post(
        "/api/pages?include_body=false",
        json={
            "source_id": "default",
            "slug": "notes/digest",
            "title": "Digest",
            "type": "note",
            "body": body,
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["body_sha256"] == metadata["body_sha256"]
    assert payload["body_etag"] == metadata["body_etag"]
    assert payload["body_bytes"] == metadata["body_bytes"]
    assert payload["page"]["body_sha256"] == metadata["body_sha256"]
    assert payload["page"]["body_etag"] == metadata["body_etag"]
    assert payload["page"]["body_bytes"] == metadata["body_bytes"]
    assert "body" not in payload["page"]


def test_page_read_metadata_head_and_list_without_body(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)
    body = "# Digest Routes\n\nRead without body."
    metadata = _body_metadata(body)

    response = client.post(
        "/api/pages",
        json={
            "source_id": "default",
            "slug": "notes/digest-routes",
            "title": "Digest Routes",
            "type": "note",
            "body": body,
        },
    )
    assert response.status_code == 200

    page = client.get("/api/pages/default/notes/digest-routes?include_body=false")
    assert page.status_code == 200
    page_payload = page.json()
    assert page_payload["slug"] == "notes/digest-routes"
    assert "body" not in page_payload
    assert page_payload["body_sha256"] == metadata["body_sha256"]
    assert page_payload["body_etag"] == metadata["body_etag"]
    assert page_payload["body_bytes"] == metadata["body_bytes"]

    head = client.head("/api/pages/default/notes/digest-routes")
    assert head.status_code == 200
    assert head.content == b""
    assert head.headers["etag"] == metadata["body_etag"]
    assert head.headers["x-body-sha256"] == metadata["body_sha256"]
    assert head.headers["x-body-bytes"] == str(metadata["body_bytes"])
    assert head.headers["x-brain-body-sha256"] == metadata["body_sha256"]
    assert head.headers["x-brain-body-bytes"] == str(metadata["body_bytes"])
    assert head.headers["x-brain-updated-at"]

    metadata_response = client.get("/api/pages/default/notes/digest-routes/metadata")
    assert metadata_response.status_code == 200
    metadata_payload = metadata_response.json()
    assert metadata_payload["slug"] == "notes/digest-routes"
    assert "body" not in metadata_payload
    assert metadata_payload["body_sha256"] == metadata["body_sha256"]
    assert metadata_payload["body_etag"] == metadata["body_etag"]
    assert metadata_payload["body_bytes"] == metadata["body_bytes"]

    pages = client.get("/api/pages?include_body=false")
    assert pages.status_code == 200
    listed = [page for page in pages.json() if page["slug"] == "notes/digest-routes"]
    assert len(listed) == 1
    assert "body" not in listed[0]
    assert listed[0]["body_sha256"] == metadata["body_sha256"]
    assert listed[0]["body_etag"] == metadata["body_etag"]
    assert listed[0]["body_bytes"] == metadata["body_bytes"]


def test_search_results_include_body_digest_metadata(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)
    body = "# Digest Search\n\nneedle digest metadata search"
    metadata = _body_metadata(body)

    response = client.post(
        "/api/pages",
        json={
            "source_id": "default",
            "slug": "notes/digest-search",
            "title": "Digest Search",
            "type": "note",
            "body": body,
        },
    )
    assert response.status_code == 200

    get_search = client.get("/api/search?q=needle digest metadata&source_id=default&mode=fts")
    assert get_search.status_code == 200
    match = next(item for item in get_search.json() if item["slug"] == "notes/digest-search")
    assert match["body_sha256"] == metadata["body_sha256"]
    assert match["body_etag"] == metadata["body_etag"]
    assert match["body_bytes"] == metadata["body_bytes"]
    assert "body" not in match

    post_search = client.post(
        "/api/search",
        json={"q": "needle digest metadata", "source_id": "default", "mode": "hybrid", "limit": 5},
    )
    assert post_search.status_code == 200
    match = next(item for item in post_search.json() if item["slug"] == "notes/digest-search")
    assert match["body_sha256"] == metadata["body_sha256"]


def test_page_upsert_conditional_hash_headers(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)
    original = "# Conditional\n\nOriginal"
    updated = "# Conditional\n\nUpdated"
    original_metadata = _body_metadata(original)
    updated_metadata = _body_metadata(updated)

    created = client.post(
        "/api/pages",
        json={"source_id": "default", "slug": "notes/conditional", "body": original},
    )
    assert created.status_code == 200

    mismatch = client.post(
        "/api/pages",
        headers={"If-Match": '"sha256:0000000000000000000000000000000000000000000000000000000000000000"'},
        json={"source_id": "default", "slug": "notes/conditional", "body": updated},
    )
    assert mismatch.status_code == 412
    assert mismatch.json()["body_sha256"] == original_metadata["body_sha256"]
    assert client.get("/api/pages/default/notes/conditional").json()["body"] == original

    success = client.post(
        "/api/pages?include_body=false",
        headers={"If-Match": original_metadata["body_etag"]},
        json={"source_id": "default", "slug": "notes/conditional", "body": updated},
    )
    assert success.status_code == 200
    assert success.json()["body_sha256"] == updated_metadata["body_sha256"]

    create_only = client.post(
        "/api/pages",
        headers={"If-None-Match": "*"},
        json={"source_id": "default", "slug": "notes/conditional", "body": "should not overwrite"},
    )
    assert create_only.status_code == 412
    assert create_only.json()["body_sha256"] == updated_metadata["body_sha256"]


def test_agent_operating_guide_api_alias(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)

    response = client.get("/api/agent-operating-guide.md")

    assert response.status_code == 200
    assert "Agent Brain Notepad - Agent Operating Guide" in response.text
    assert "curl \"http://127.0.0.1:8787/api/agent-operating-guide.md\"" in response.text


def test_license_endpoint(tmp_path):
    app = create_app(tmp_path / "brain.sqlite3", content_root=tmp_path / "md")
    client = TestClient(app)

    response = client.get("/license")

    assert response.status_code == 200
    assert "GNU AFFERO GENERAL PUBLIC LICENSE" in response.text
