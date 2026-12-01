#!/usr/bin/env python3
"""Fail-closed packaging gate for dependency metadata.

Authoritative pins live in ``pyproject.toml`` ``[project].dependencies`` and
``[project.optional-dependencies].dev``. ``scripts/requirements.txt`` and
``scripts/requirements-dev.txt`` are pip-install mirrors and must not drift.

Exits 0 when manifests agree and required core packages are pinned with ``==``.
Exits 1 with a mismatch report otherwise. Stdlib on 3.11+; on 3.10 install
``tomli`` before running (CI does this).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError as exc:  # pragma: no cover - env misconfig
        raise SystemExit(
            "check_packaging requires tomllib (3.11+) or tomli on 3.10. "
            "Install with: python3 -m pip install 'tomli>=2'"
        ) from exc

REPO_ROOT = Path(__file__).resolve().parent.parent
PYPROJECT = REPO_ROOT / "pyproject.toml"
REQUIREMENTS_TXT = REPO_ROOT / "scripts" / "requirements.txt"
REQUIREMENTS_DEV = REPO_ROOT / "scripts" / "requirements-dev.txt"

# Core scientific runtime; packaging must never install without these pins.
REQUIRED_CORE = frozenset({"pandas", "numpy", "openpyxl"})

_PIN_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*==\s*([^\s;#]+)")

_FIX_HINT = (
    "Fix by aligning == pins across pyproject.toml and "
    "scripts/requirements*.txt (pyproject.toml is authoritative)."
)


def _normalize(name: str) -> str:
    """PEP 503 normalization so ``foo_bar`` and ``foo-bar`` compare equal."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _requirement_name(spec: str) -> tuple[str, str | None]:
    """Split a PEP 508 ``name==version`` (or bare name) into name + version."""
    cleaned = spec.strip()
    match = _PIN_RE.match(cleaned)
    if match:
        return _normalize(match.group(1)), match.group(2)
    # Non-== specs are reported as name-only (no version to parity-check).
    name = re.split(r"[<>=!~;\s\[]", cleaned, maxsplit=1)[0]
    return _normalize(name), None


def pyproject_dependency_pins(path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Return (runtime_pins, dev_pins) from PEP 621 project tables."""
    with path.open("rb") as handle:
        data = tomllib.load(handle)
    project = data.get("project")
    if not isinstance(project, dict):
        raise ValueError(f"{path.name}: missing [project] table")

    def collect(entries: object, label: str) -> dict[str, str]:
        if not isinstance(entries, list):
            raise ValueError(f"{path.name}: {label} must be a list of requirement strings")
        pins: dict[str, str] = {}
        for item in entries:
            if not isinstance(item, str):
                raise ValueError(f"{path.name}: {label} entries must be strings")
            name, version = _requirement_name(item)
            if version is None:
                raise ValueError(
                    f"{path.name}: {label} entry '{item}' must use an exact == pin"
                )
            pins[name] = version
        return pins

    runtime = collect(project.get("dependencies", []), "[project].dependencies")
    optional = project.get("optional-dependencies", {})
    if not isinstance(optional, dict):
        raise ValueError(f"{path.name}: [project.optional-dependencies] must be a table")
    dev = collect(optional.get("dev", []), "[project.optional-dependencies].dev")
    return runtime, dev


def requirements_pins(path: Path) -> dict[str, str]:
    """Return {normalized_name: version} for ``name==version`` lines."""
    pins: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        match = _PIN_RE.match(line)
        if match:
            pins[_normalize(match.group(1))] = match.group(2)
    return pins


def requirements_dev_includes_runtime(path: Path) -> bool:
    """True when the dev requirements file includes the runtime requirements."""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if line in {"-r requirements.txt", "-r ./requirements.txt"}:
            return True
    return False


def diff_pins(
    left_label: str,
    left: dict[str, str],
    right_label: str,
    right: dict[str, str],
) -> list[str]:
    """Report asymmetric or mismatched pins between two manifests."""
    problems: list[str] = []
    for name in sorted(set(left) | set(right)):
        if name not in left:
            problems.append(f"{name}: only in {right_label} ({right[name]})")
        elif name not in right:
            problems.append(f"{name}: only in {left_label} ({left[name]})")
        elif left[name] != right[name]:
            problems.append(
                f"{name}: {left_label} has {left[name]}, "
                f"{right_label} has {right[name]}"
            )
    return problems


def collect_problems() -> list[str]:
    """Gather missing-file, core-dep, and parity failures."""
    problems: list[str] = []

    for path, label in (
        (PYPROJECT, "pyproject.toml"),
        (REQUIREMENTS_TXT, "scripts/requirements.txt"),
        (REQUIREMENTS_DEV, "scripts/requirements-dev.txt"),
    ):
        if not path.is_file():
            problems.append(f"missing required packaging file: {label}")

    if problems:
        return problems

    try:
        runtime, dev = pyproject_dependency_pins(PYPROJECT)
    except ValueError as exc:
        return [str(exc)]

    missing_core = sorted(REQUIRED_CORE - set(runtime))
    if missing_core:
        problems.append(
            "pyproject.toml [project].dependencies missing required core "
            f"packages: {', '.join(missing_core)}"
        )

    problems += diff_pins(
        "pyproject.toml [project].dependencies",
        runtime,
        "scripts/requirements.txt",
        requirements_pins(REQUIREMENTS_TXT),
    )
    problems += diff_pins(
        "pyproject.toml [project.optional-dependencies].dev",
        dev,
        "scripts/requirements-dev.txt",
        requirements_pins(REQUIREMENTS_DEV),
    )
    if not requirements_dev_includes_runtime(REQUIREMENTS_DEV):
        problems.append(
            "scripts/requirements-dev.txt must include "
            "'-r requirements.txt' so runtime pins install with the dev set"
        )
    return problems


def main() -> int:
    """Run the packaging gate and print a mismatch report."""
    problems = collect_problems()
    if problems:
        lines = "\n".join(f"  - {problem}" for problem in problems)
        print(
            f"Fail-closed packaging check failed:\n{lines}\n{_FIX_HINT}",
            file=sys.stderr,
        )
        return 1
    print(
        "Packaging OK: pyproject.toml present; core deps pinned; "
        "requirements mirrors aligned."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
