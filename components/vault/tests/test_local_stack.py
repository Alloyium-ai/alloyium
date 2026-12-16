"""Exercise persistence and conservative recovery on disposable storage."""
import os

import pytest

from scripts.local_stack import prepare


def test_refuses_partial_restore(tmp_path):
    root = tmp_path / "vault data"
    previous = os.umask(0o077)
    try:
        token = prepare(root)
        assert prepare(root) == token
        assert (root / "current/bootstrap").stat().st_mode & 0o777 == 0o400
        key = root / "current/.keyfile"
        key.unlink()
        with pytest.raises(RuntimeError, match="Incomplete"):
            prepare(root)
        assert not key.exists()
    finally:
        os.umask(previous)


def test_refuses_populated_unrecognized_storage(tmp_path):
    (tmp_path / "old.kdbx").write_bytes(b"existing fixture")
    with pytest.raises(RuntimeError, match="Non-empty"):
        prepare(tmp_path)
    assert not (tmp_path / "current").exists()
