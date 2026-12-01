"""Numerical regression against coordinated scientific reference fixtures."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd  # type: ignore[import-untyped]

from scripts.processor import detect_gaps, detect_jumps, detect_outliers

FIXTURE_DIR = (
    Path(__file__).resolve().parents[2]
    / "tests"
    / "fixtures"
    / "scientific-reference"
    / "v1"
)
CONTRACT_DOC = (
    Path(__file__).resolve().parents[2]
    / "docs"
    / "scientific-reference-contract.md"
)


def _load_json(name: str) -> dict[str, Any]:
    """Load a JSON blob from the scientific-reference fixture directory."""
    with (FIXTURE_DIR / name).open(encoding="utf-8") as handle:
        return json.load(handle)


def test_ref_contract_version() -> None:
    """Contract version and id stay aligned across fixture JSON files."""
    expected = _load_json("expected.json")
    manifest = _load_json("manifest.json")
    assert expected["contract_version"] == "1.0.0"  # nosec B101
    assert (  # nosec B101
        manifest["contract_version"] == expected["contract_version"]
    )
    assert manifest["contract_id"] == expected["contract_id"]  # nosec B101
    assert CONTRACT_DOC.is_file()  # nosec B101


def test_ref_jump_indices() -> None:
    """Jump detector indices match the coordinated golden fixture."""
    expected = _load_json("expected.json")["discontinuity_jumps"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_jumps.csv")
    jumps = detect_jumps(
        frame,
        "value",
        window_size=expected["window_size"],
        threshold=expected["threshold"],
    )
    assert jumps == expected["indices"]  # nosec B101


def test_ref_outlier_indices() -> None:
    """Outlier detector indices match the coordinated golden fixture."""
    expected = _load_json("expected.json")["discontinuity_outliers"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_outliers.csv")
    outliers = detect_outliers(
        frame,
        value_col="value",
        window_size=expected["window_size"],
        threshold=expected["threshold"],
    )
    assert outliers == expected["indices"]  # nosec B101


def test_ref_gap_indices() -> None:
    """Gap detector indices match the coordinated golden fixture."""
    expected = _load_json("expected.json")["discontinuity_gaps"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_gaps.csv")
    gaps = detect_gaps(
        frame,
        time_col="Time (Seconds)",
        threshold_factor=expected["threshold_factor"],
    )
    assert gaps == expected["indices"]  # nosec B101
