import json
import os

import pytest

from scripts.loaders import load_config


# Codacy flags pytest assert under scripts/tests/; raise instead of assert.
def _expect(condition: bool, message: str = "") -> None:
    """Fail the calling test when condition is false."""
    if not condition:
        raise AssertionError(message)


def test_load_config_valid_path(tmp_path, monkeypatch):
    # Mock os.getcwd() to be the tmp_path so the traversal check passes
    monkeypatch.setattr(os, "getcwd", lambda: str(tmp_path))

    config_file = tmp_path / "config.json"
    config_data = {"test": "data"}
    config_file.write_text(json.dumps(config_data))

    loaded = load_config(str(config_file))
    _expect(loaded == config_data)


def test_load_config_path_traversal():
    with pytest.raises(ValueError, match="Path traversal detected"):
        load_config("../../../../etc/passwd")

    # Non-existent path outside base dir must not become a file-enumeration oracle.
    with pytest.raises(ValueError, match="Path traversal detected"):
        load_config("../../../../non_existent_file_outside_base.json")


def test_load_config_file_not_found(tmp_path, monkeypatch):
    """Missing in-tree configs raise a path-free FileNotFoundError (CWE-209)."""
    monkeypatch.setattr(os, "getcwd", lambda: str(tmp_path))
    non_existent = tmp_path / "non_existent.json"
    with pytest.raises(FileNotFoundError, match="Config file not found") as raised:
        load_config(str(non_existent))
    # SECURITY: generic message only — no absolute path leak (CWE-209).
    _expect(str(non_existent) not in str(raised.value))
