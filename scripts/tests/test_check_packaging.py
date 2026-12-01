"""Tests for the fail-closed packaging gate."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts import check_packaging as cp


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _good_tree(root: Path) -> tuple[Path, Path, Path]:
    """Create a minimal packaging tree that should pass the gate."""
    pyproject = root / "pyproject.toml"
    req = root / "scripts" / "requirements.txt"
    req_dev = root / "scripts" / "requirements-dev.txt"
    _write(
        pyproject,
        """
[project]
name = "demo"
dependencies = [
  "pandas==2.3.3",
  "numpy==2.2.6",
  "openpyxl==3.1.5",
]
[project.optional-dependencies]
dev = [
  "pytest==9.2.0",
]
""".lstrip(),
    )
    _write(
        req,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\n",
    )
    _write(
        req_dev,
        "-r requirements.txt\npytest==9.2.0\n",
    )
    return pyproject, req, req_dev


@pytest.fixture
def packaging_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Point the packaging module at an isolated temporary tree."""
    pyproject, req, req_dev = _good_tree(tmp_path)
    monkeypatch.setattr(cp, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(cp, "PYPROJECT", pyproject)
    monkeypatch.setattr(cp, "REQUIREMENTS_TXT", req)
    monkeypatch.setattr(cp, "REQUIREMENTS_DEV", req_dev)
    return tmp_path


def test_collect_problems_accepts_aligned_manifests(packaging_paths: Path) -> None:
    assert cp.collect_problems() == []
    assert cp.main() == 0


def test_missing_pyproject_fails(packaging_paths: Path) -> None:
    cp.PYPROJECT.unlink()
    problems = cp.collect_problems()
    assert any("missing required packaging file: pyproject.toml" in p for p in problems)
    assert cp.main() == 1


def test_missing_core_dependency_fails(packaging_paths: Path) -> None:
    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = [
  "pandas==2.3.3",
  "numpy==2.2.6",
]
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    _write(cp.REQUIREMENTS_TXT, "pandas==2.3.3\nnumpy==2.2.6\n")
    problems = cp.collect_problems()
    assert any("missing required core packages: openpyxl" in p for p in problems)


def test_requirements_drift_fails(packaging_paths: Path) -> None:
    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.4\n",
    )
    problems = cp.collect_problems()
    assert any("openpyxl:" in p and "3.1.5" in p and "3.1.4" in p for p in problems)


def test_dev_requirements_must_include_runtime(packaging_paths: Path) -> None:
    _write(cp.REQUIREMENTS_DEV, "pytest==9.2.0\n")
    problems = cp.collect_problems()
    assert any("-r requirements.txt" in p for p in problems)


def test_non_exact_pin_in_pyproject_fails(packaging_paths: Path) -> None:
    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = [
  "pandas==2.3.3",
  "numpy>=2.2.6",
  "openpyxl==3.1.5",
]
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    problems = cp.collect_problems()
    assert any("must use an exact == pin" in p for p in problems)


def test_repo_packaging_currently_passes() -> None:
    """Integration: the checked-in manifests must satisfy the gate."""
    assert cp.collect_problems() == []
