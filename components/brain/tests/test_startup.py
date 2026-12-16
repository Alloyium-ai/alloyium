"""Storage and listener defaults for local and container deployments."""

import os
import secrets
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
import uvicorn
from fastapi.testclient import TestClient

from brain_notepad import __main__ as cli
from brain_notepad.api import create_app
from brain_notepad.store import BrainStore


@pytest.fixture(autouse=True)
def local_settings(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name in ("BRAIN_NOTEPAD_CONTENT_ROOT", "BRAIN_NOTEPAD_DB", "BRAIN_API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def test_custom_databases_have_independent_markdown(tmp_path):
    path = tmp_path / "notes.db"
    app = create_app(path)
    with closing(app.state.store) as store, TestClient(app) as client:
        assert store.content_root == tmp_path / "notes.db.brain-content"
        page = {"slug": "notes/local", "body": "sample text"}
        assert client.post("/api/pages", json=page).status_code == 200
    for other in ("notes.sqlite3", "other.db", "subdir/notes.db"):
        app = create_app(tmp_path / other)
        with closing(app.state.store), TestClient(app) as client:
            assert client.get("/api/pages/default/notes/local").status_code == 404
    with closing(BrainStore(path)) as reopened:
        assert "sample text" in reopened.read_markdown_file("default", "notes/local")


def test_default_layout_and_content_root_precedence(tmp_path, monkeypatch):
    path = tmp_path / "brain-notepad.sqlite3"
    with closing(create_app(path).state.store) as store:
        assert store.content_root == tmp_path / "brain-notepad-content"
    monkeypatch.setenv("BRAIN_NOTEPAD_CONTENT_ROOT", str(tmp_path / "from-env"))
    with closing(create_app(tmp_path / "custom.db").state.store) as store:
        assert store.content_root == tmp_path / "from-env"
    with closing(create_app(tmp_path / "explicit.db", content_root=tmp_path / "chosen").state.store) as store:
        assert store.content_root == tmp_path / "chosen"


def test_cli_matches_reembed_storage(tmp_path, monkeypatch):
    db = tmp_path / "service.db"
    root = tmp_path / "manual"
    monkeypatch.setenv("BRAIN_NOTEPAD_DB", str(db))
    monkeypatch.setenv("BRAIN_NOTEPAD_CONTENT_ROOT", str(root))
    monkeypatch.setattr(sys, "argv", ["brain-notepad", "reembed"])
    cli.main()
    assert db.is_file() and root.is_dir()
    stores = []

    def capture(app, **kwargs):
        with closing(app.state.store) as store:
            stores.append((store.db_path, store.content_root))

    monkeypatch.setattr(uvicorn, "run", capture)
    monkeypatch.setattr(sys, "argv", ["brain-notepad", "serve", "--host", "::1"])
    cli.main()
    assert stores == [(db, root)]
    monkeypatch.setattr(sys, "argv", ["brain-notepad", "serve", "--db", "different.db", "--content-root", "md"])
    cli.main()
    assert tuple(map(str, stores[-1])) == ("different.db", "md")


@pytest.mark.parametrize("host", ["0.0.0.0", "::", "service.example"])
def test_network_listener_requires_token(host, monkeypatch, capsys):
    monkeypatch.setattr(uvicorn, "run", lambda *a, **kw: pytest.fail("unexpected listener"))
    monkeypatch.setattr(sys, "argv", ["brain-notepad", "serve", "--host", host])
    for token in ("", "   "):
        monkeypatch.setenv("BRAIN_API_TOKEN", token)
        with pytest.raises(SystemExit) as caught:
            cli.main()
        assert caught.value.code == 2
        assert "BRAIN_API_TOKEN" in capsys.readouterr().err


def test_authenticated_service(monkeypatch):
    token = secrets.token_hex()
    monkeypatch.setenv("BRAIN_API_TOKEN", token)
    monkeypatch.setattr(sys, "argv", ["brain-notepad", "serve", "--host", "0.0.0.0"])

    def check(app, **kwargs):
        assert kwargs["host"] == "0.0.0.0"
        with closing(app.state.store), TestClient(app) as client:
            assert client.get("/api/health").status_code == 200
            assert client.get("/api/sources").status_code == 401
            assert client.get("/api/sources", headers={"X-API-Key": "invalid"}).status_code == 401
            headers = {"Authorization": f"Bearer {token}"}
            assert client.get("/api/sources", headers=headers).status_code == 200

    monkeypatch.setattr(uvicorn, "run", check)
    cli.main()


def test_factory_import_is_side_effect_free_and_asgi_still_loads(tmp_path):
    env = dict(os.environ, PYTHONPATH=str(Path(cli.__file__).resolve().parents[1]))
    subprocess.run(
        [sys.executable, "-c", """
from pathlib import Path
import brain_notepad.api as api
assert not Path('brain-notepad.sqlite3').exists()
assert not Path('brain-notepad-content').exists()
from brain_notepad.api import app
assert app is api.app
assert app.state.store.db_path == Path('brain-notepad.sqlite3')
app.state.store.close()
"""],
        cwd=tmp_path,
        env=env,
        check=True,
    )
