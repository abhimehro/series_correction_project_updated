#!/usr/bin/env python3
"""Fail-closed packaging gate for dependency metadata.

Authoritative pins live in ``pyproject.toml`` ``[project].dependencies`` and
``[project.optional-dependencies].dev``. Root ``requirements.txt`` plus
``scripts/requirements*.txt`` are pip-install mirrors and must not drift.

Exits 0 when manifests agree and required core packages are pinned with ``==``.
Exits 1 with a mismatch report otherwise. Stdlib on 3.11+; on 3.10 install a
pinned ``tomli`` wheel before running (CI does this).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import NamedTuple

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError as exc:  # pragma: no cover - env misconfig
        raise SystemExit(
            "check_packaging requires tomllib (3.11+) or tomli on 3.10. "
            "Install with: python3 -m pip install --only-binary=:all: tomli==2.5.0"
        ) from exc

REPO_ROOT = Path(__file__).resolve().parent.parent
_REQUIREMENTS_NAME = "requirements.txt"
_SCRIPTS_REQUIREMENTS_LABEL = f"scripts/{_REQUIREMENTS_NAME}"
PYPROJECT = REPO_ROOT / "pyproject.toml"
REQUIREMENTS_ROOT = REPO_ROOT / _REQUIREMENTS_NAME
REQUIREMENTS_TXT = REPO_ROOT / "scripts" / _REQUIREMENTS_NAME
REQUIREMENTS_DEV = REPO_ROOT / "scripts" / "requirements-dev.txt"

# Core scientific runtime; packaging must never install without these pins.
REQUIRED_CORE = frozenset({"pandas", "numpy", "openpyxl"})

# Bare ``name==version`` only: no extras, markers, URLs, or PEP 440 wildcards.
_EXACT_PIN_RE = re.compile(
    r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*==\s*([0-9A-Za-z][0-9A-Za-z._+]*)\s*$"
)

_FIX_HINT = (
    f"Fix by aligning == pins across pyproject.toml, {_REQUIREMENTS_NAME}, and "
    "scripts/requirements*.txt (pyproject.toml is authoritative)."
)

_REQUIRED_FILES = (
    (PYPROJECT, "pyproject.toml"),
    (REQUIREMENTS_ROOT, _REQUIREMENTS_NAME),
    (REQUIREMENTS_TXT, _SCRIPTS_REQUIREMENTS_LABEL),
    (REQUIREMENTS_DEV, "scripts/requirements-dev.txt"),
)

_DEV_INCLUDES_RUNTIME = frozenset(
    {f"-r {_REQUIREMENTS_NAME}", f"-r ./{_REQUIREMENTS_NAME}"}
)


def _normalize(name: str) -> str:
    """PEP 503 normalization so ``foo_bar`` and ``foo-bar`` compare equal."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _parse_exact_pin(spec: str) -> tuple[str, str]:
    """Parse a bare ``name==version`` pin; reject markers, extras, wildcards."""
    cleaned = spec.strip()
    match = _EXACT_PIN_RE.fullmatch(cleaned)
    if match is None:
        raise ValueError(f"must use an exact == pin without markers/extras: '{spec}'")
    return _normalize(match.group(1)), match.group(2)


def _record_pin(pins: dict[str, str], name: str, version: str, *, where: str) -> None:
    """Store a pin; reject conflicting versions for the same normalized name."""
    existing = pins.get(name)
    if existing is not None and existing != version:
        raise ValueError(f"{where}: conflicting pins for {name}: {existing} vs {version}")
    pins[name] = version


def _collect_exact_pins(entries: object, *, source: str, label: str) -> dict[str, str]:
    """Require a list of ``name==version`` strings; return normalized pins."""
    if not isinstance(entries, list):
        raise ValueError(f"{source}: {label} must be a list of requirement strings")
    pins: dict[str, str] = {}
    where = f"{source}: {label}"
    for item in entries:
        if not isinstance(item, str):
            raise ValueError(f"{where} entries must be strings")
        try:
            name, version = _parse_exact_pin(item)
        except ValueError as exc:
            raise ValueError(f"{where} entry {exc}") from exc
        _record_pin(pins, name, version, where=where)
    return pins


def _project_table(path: Path) -> dict[str, object]:
    """Load ``[project]`` from a pyproject.toml path."""
    with path.open("rb") as handle:
        data = tomllib.load(handle)
    project = data.get("project")
    if not isinstance(project, dict):
        raise ValueError(f"{path.name}: missing [project] table")
    return project


def pyproject_dependency_pins(path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Return (runtime_pins, dev_pins) from PEP 621 project tables."""
    project = _project_table(path)
    runtime = _collect_exact_pins(
        project.get("dependencies", []),
        source=path.name,
        label="[project].dependencies",
    )
    optional = project.get("optional-dependencies", {})
    if not isinstance(optional, dict):
        raise ValueError(f"{path.name}: [project.optional-dependencies] must be a table")
    dev = _collect_exact_pins(
        optional.get("dev", []),
        source=path.name,
        label="[project.optional-dependencies].dev",
    )
    return runtime, dev


def _unsupported_directive(
    line: str,
    *,
    label: str,
    allowed_includes: frozenset[str],
) -> str | None:
    """Return a problem for an unexpected ``-`` directive, or None if allowlisted."""
    if line in allowed_includes:
        return None
    return f"{label}: unsupported requirements directive '{line}'"


def _requirement_line_problem(
    line: str,
    *,
    label: str,
    pins: dict[str, str],
) -> str | None:
    """Record an exact pin; return a problem string when the line is invalid."""
    try:
        name, version = _parse_exact_pin(line)
        _record_pin(pins, name, version, where=label)
    except ValueError as exc:
        message = str(exc)
        return (
            message
            if "conflicting pins" in message
            else f"{label}: unsupported or non-exact requirement '{line}'"
        )
    return None


def requirements_pins(
    path: Path,
    *,
    label: str,
    allowed_includes: frozenset[str] = frozenset(),
) -> tuple[dict[str, str], list[str]]:
    """Parse a requirements mirror; reject non-exact pins and unexpected includes."""
    pins: dict[str, str] = {}
    problems: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("-"):
            problem = _unsupported_directive(
                line, label=label, allowed_includes=allowed_includes
            )
        else:
            problem = _requirement_line_problem(line, label=label, pins=pins)
        if problem:
            problems.append(problem)
    return pins, problems


def requirements_dev_includes_runtime(path: Path) -> bool:
    """True when the dev requirements file includes the runtime requirements."""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if line in _DEV_INCLUDES_RUNTIME:
            return True
    return False


class _PinSide(NamedTuple):
    """One side of a pin comparison: human label + normalized name→version map."""

    label: str
    pins: dict[str, str]


def _pin_problem(name: str, left: _PinSide, right: _PinSide) -> str | None:
    """Describe one asymmetric or mismatched pin, or None when aligned."""
    if name not in left.pins:
        return f"{name}: only in {right.label} ({right.pins[name]})"
    if name not in right.pins:
        return f"{name}: only in {left.label} ({left.pins[name]})"
    if left.pins[name] != right.pins[name]:
        return (
            f"{name}: {left.label} has {left.pins[name]}, "
            f"{right.label} has {right.pins[name]}"
        )
    return None


def diff_pins(
    left_label: str,
    left: dict[str, str],
    right_label: str,
    right: dict[str, str],
) -> list[str]:
    """Report asymmetric or mismatched pins between two manifests."""
    left_side = _PinSide(left_label, left)
    right_side = _PinSide(right_label, right)
    problems: list[str] = []
    for name in sorted(set(left) | set(right)):
        problem = _pin_problem(name, left_side, right_side)
        if problem:
            problems.append(problem)
    return problems


def _missing_file_problems() -> list[str]:
    """Return problems for required packaging files that are absent."""
    return [
        f"missing required packaging file: {label}"
        for path, label in _REQUIRED_FILES
        if not path.is_file()
    ]


class _MirrorSpec(NamedTuple):
    """Path/label (+ optional -r allowlist) for one requirements mirror."""

    path: Path
    label: str
    allowed_includes: frozenset[str] = frozenset()


def _mirror_and_diff(
    left_label: str,
    left: dict[str, str],
    mirror: _MirrorSpec,
) -> list[str]:
    """Parse one mirror and diff it against the authoritative pin map."""
    right, parse_problems = requirements_pins(
        mirror.path,
        label=mirror.label,
        allowed_includes=mirror.allowed_includes,
    )
    return parse_problems + diff_pins(left_label, left, mirror.label, right)


def _parity_problems(runtime: dict[str, str], dev: dict[str, str]) -> list[str]:
    """Compare pyproject pins against every requirements mirror."""
    problems = _mirror_and_diff(
        "pyproject.toml [project].dependencies",
        runtime,
        _MirrorSpec(REQUIREMENTS_ROOT, _REQUIREMENTS_NAME),
    )
    problems += _mirror_and_diff(
        "pyproject.toml [project].dependencies",
        runtime,
        _MirrorSpec(REQUIREMENTS_TXT, _SCRIPTS_REQUIREMENTS_LABEL),
    )
    problems += _mirror_and_diff(
        "pyproject.toml [project.optional-dependencies].dev",
        dev,
        _MirrorSpec(REQUIREMENTS_DEV, "scripts/requirements-dev.txt", _DEV_INCLUDES_RUNTIME),
    )
    if not requirements_dev_includes_runtime(REQUIREMENTS_DEV):
        problems.append(
            "scripts/requirements-dev.txt must include "
            f"'-r {_REQUIREMENTS_NAME}' so runtime pins install with the dev set"
        )
    return problems


def collect_problems() -> list[str]:
    """Gather missing-file, core-dep, and parity failures."""
    problems = _missing_file_problems()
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
    problems += _parity_problems(runtime, dev)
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
