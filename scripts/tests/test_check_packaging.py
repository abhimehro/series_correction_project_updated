"""Tests for the fail-closed packaging gate."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts import check_packaging as cp


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _good_tree(root: Path) -> None:
    """Create a minimal packaging tree that should pass the gate."""
    _write(
        root / "pyproject.toml",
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
    runtime = "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\n"
    _write(root / "requirements.txt", runtime)
    _write(root / "scripts" / "requirements.txt", runtime)
    _write(root / "scripts" / "requirements-dev.txt", "-r requirements.txt\npytest==9.2.0\n")


@pytest.fixture
def packaging_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the packaging module at an isolated temporary tree."""
    _good_tree(tmp_path)
    monkeypatch.setattr(cp, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(cp, "PYPROJECT", tmp_path / "pyproject.toml")
    monkeypatch.setattr(cp, "REQUIREMENTS_ROOT", tmp_path / "requirements.txt")
    monkeypatch.setattr(cp, "REQUIREMENTS_TXT", tmp_path / "scripts" / "requirements.txt")
    monkeypatch.setattr(cp, "REQUIREMENTS_DEV", tmp_path / "scripts" / "requirements-dev.txt")
    monkeypatch.setattr(
        cp,
        "_REQUIRED_FILES",
        (
            (tmp_path / "pyproject.toml", "pyproject.toml"),
            (tmp_path / "requirements.txt", "requirements.txt"),
            (tmp_path / "scripts" / "requirements.txt", "scripts/requirements.txt"),
            (tmp_path / "scripts" / "requirements-dev.txt", "scripts/requirements-dev.txt"),
        ),
    )
    return tmp_path


def test_collect_problems_accepts_aligned_manifests(packaging_paths: Path) -> None:
    assert cp.collect_problems() == []
    assert cp.main() == 0


def test_missing_pyproject_fails(packaging_paths: Path) -> None:
    cp.PYPROJECT.unlink()
    problems = cp.collect_problems()
    assert any("missing required packaging file: pyproject.toml" in p for p in problems)
    assert cp.main() == 1


def test_missing_root_requirements_fails(packaging_paths: Path) -> None:
    cp.REQUIREMENTS_ROOT.unlink()
    problems = cp.collect_problems()
    assert any("missing required packaging file: requirements.txt" in p for p in problems)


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
    _write(cp.REQUIREMENTS_ROOT, "pandas==2.3.3\nnumpy==2.2.6\n")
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


def test_root_requirements_drift_fails(packaging_paths: Path) -> None:
    _write(
        cp.REQUIREMENTS_ROOT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.4\n",
    )
    problems = cp.collect_problems()
    assert any("openpyxl:" in p and "requirements.txt" in p for p in problems)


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


def test_wildcard_pin_rejected(packaging_paths: Path) -> None:
    """PEP 440 wildcards must not count as exact == pins (Sinatra P1)."""
    runtime = "pandas==2.3.3\nnumpy==2.*\nopenpyxl==3.1.5\n"
    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = [
  "pandas==2.3.3",
  "numpy==2.*",
  "openpyxl==3.1.5",
]
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    _write(cp.REQUIREMENTS_ROOT, runtime)
    _write(cp.REQUIREMENTS_TXT, runtime)
    problems = cp.collect_problems()
    assert any("exact == pin" in p and "numpy==2.*" in p for p in problems)
    assert cp.main() == 1


def test_environment_marker_rejected(packaging_paths: Path) -> None:
    """Markers must not be silently stripped from pins (Sinatra P1)."""
    marked = 'numpy==2.2.6; python_version < "3.10"'
    _write(
        cp.REQUIREMENTS_TXT,
        f"pandas==2.3.3\n{marked}\nopenpyxl==3.1.5\n",
    )
    problems = cp.collect_problems()
    assert any("non-exact requirement" in p and marked in p for p in problems)
    assert cp.main() == 1


def test_nonexact_mirror_line_rejected(packaging_paths: Path) -> None:
    """Extra non-exact mirror lines must fail closed (Sinatra P1)."""
    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\nrequests>=2\n",
    )
    problems = cp.collect_problems()
    assert any("non-exact requirement" in p and "requests>=2" in p for p in problems)
    assert cp.main() == 1


def test_unexpected_requirements_include_rejected(packaging_paths: Path) -> None:
    """Unexpected -r includes must fail closed (Sinatra P1)."""
    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\n-r extra.txt\n",
    )
    problems = cp.collect_problems()
    assert any("unsupported requirements directive" in p and "-r extra.txt" in p for p in problems)
    assert cp.main() == 1


def test_conflicting_duplicate_pins_rejected(packaging_paths: Path) -> None:
    """Conflicting duplicate pins must fail closed (CodeRabbit)."""
    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.4\nopenpyxl==3.1.5\n",
    )
    problems = cp.collect_problems()
    assert any("conflicting pins for openpyxl" in p for p in problems)
    assert cp.main() == 1

    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = [
  "pandas==2.3.3",
  "numpy==2.2.6",
  "openpyxl==3.1.4",
  "openpyxl==3.1.5",
]
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    _write(cp.REQUIREMENTS_ROOT, "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\n")
    _write(cp.REQUIREMENTS_TXT, "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\n")
    problems = cp.collect_problems()
    assert any("conflicting pins for openpyxl" in p for p in problems)


def test_package_only_on_one_side_fails(packaging_paths: Path) -> None:
    """Asymmetric pin sets (present on only one side) must fail closed."""
    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\nopenpyxl==3.1.5\nscipy==1.15.0\n",
    )
    problems = cp.collect_problems()
    assert any("scipy:" in p and "only in" in p for p in problems)

    _write(
        cp.REQUIREMENTS_TXT,
        "pandas==2.3.3\nnumpy==2.2.6\n",
    )
    problems = cp.collect_problems()
    assert any("openpyxl:" in p and "only in" in p for p in problems)


def test_malformed_pyproject_tables_fail(packaging_paths: Path) -> None:
    """Invalid dependency table shapes must surface as collect_problems errors."""
    _write(
        cp.PYPROJECT,
        """
name = "demo"
dependencies = ["pandas==2.3.3"]
""".lstrip(),
    )
    problems = cp.collect_problems()
    assert any("missing [project] table" in p for p in problems)

    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = "pandas==2.3.3"
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    problems = cp.collect_problems()
    assert any("must be a list of requirement strings" in p for p in problems)

    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = ["pandas==2.3.3", 12]
[project.optional-dependencies]
dev = ["pytest==9.2.0"]
""".lstrip(),
    )
    problems = cp.collect_problems()
    assert any("entries must be strings" in p for p in problems)

    _write(
        cp.PYPROJECT,
        """
[project]
name = "demo"
dependencies = ["pandas==2.3.3", "numpy==2.2.6", "openpyxl==3.1.5"]
optional-dependencies = ["pytest==9.2.0"]
""".lstrip(),
    )
    problems = cp.collect_problems()
    assert any("[project.optional-dependencies] must be a table" in p for p in problems)


def test_repo_packaging_currently_passes() -> None:
    """Integration: the checked-in manifests must satisfy the gate."""
    assert cp.collect_problems() == []
