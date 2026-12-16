from concurrent.futures import ThreadPoolExecutor
from fastapi.testclient import TestClient
from brain_notepad.api import create_app


def test_scope_and_corrections(tmp_path):
    app = create_app(tmp_path / "trial.db", content_root=tmp_path / "trial-md")
    with TestClient(app) as client:
        def save(name, source="notes", **meta):
            row = dict(slug="notes/"+name, source_id=source, body="shared search phrase "+name, **meta)
            assert client.post("/api/pages", json=row).status_code == 200

        save("old")
        save("new", supersedes=["notes:notes/old"], frontmatter={"author":"agent-a"})
        save("other", source="other")
        save("retired", status="archived")
        save("different", environment="other")
        save("stale", fresh_until="2000-01-01T00:00:00Z")
        save("future", valid_from="2200-01-01T00:00:00Z")
        def query(**options):
            data = dict(q="shared", source_ids=["notes"], environments=["shared"], statuses=["active"])
            return client.post("/api/search", json={**data, **options}).json()

        for mode in ("fts", "semantic", "hybrid"):
            hits = query(mode=mode, limit=1)
            assert [h["slug"] for h in hits] == ["notes/new"]
            assert hits[0]["frontmatter"]["author"] == "agent-a"
        assert {h["slug"] for h in query(include_superseded=True)} == {"notes/new", "notes/old"}
        assert {h["slug"] for h in query(include_stale=True)} == {"notes/new", "notes/stale"}
        assert not query(source_id="other")
        assert not query(authorities=["verified"])
        assert query(statuses=["archived"])[0]["slug"] == "notes/retired"
        assert query(source_ids=["other"])[0]["slug"] == "notes/other"
        assert client.get("/api/pages/notes/notes/retired/metadata").json()["status"] == "archived"
        save("retired")
        assert client.get("/api/pages/notes/notes/retired/metadata").json()["status"] == "archived"


def test_concurrent_preconditions(tmp_path):
    app = create_app(tmp_path / "race.db", content_root=tmp_path / "race-md")
    with TestClient(app) as client, ThreadPoolExecutor(8) as pool:
        for headers in ({"If-None-Match": "*"}, {"If-Match": None}):
            if "If-Match" in headers:
                headers["If-Match"] = client.get("/api/pages/default/notes/shared").json()["body_etag"]
            def put(i):
                return client.post("/api/pages", headers=headers, json={
                    "slug": "notes/shared", "body": str(i)+next(iter(headers))
                }).status_code
            assert sorted(pool.map(put, range(8))) == [200] + [412]*7
