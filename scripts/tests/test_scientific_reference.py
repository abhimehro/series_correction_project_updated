"""Numerical regression against coordinated scientific reference fixtures."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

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


def _load_json(name: str) -> dict:
    with (FIXTURE_DIR / name).open(encoding="utf-8") as handle:
        return json.load(handle)


def test_scientific_reference_contract_version_consistent() -> None:
    expected = _load_json("expected.json")
    manifest = _load_json("manifest.json")
    assert expected["contract_version"] == "1.0.0"
    assert manifest["contract_version"] == expected["contract_version"]
    assert manifest["contract_id"] == expected["contract_id"]
    assert CONTRACT_DOC.is_file()


def test_scientific_reference_jump_indices() -> None:
    expected = _load_json("expected.json")["discontinuity_jumps"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_jumps.csv")
    jumps = detect_jumps(
        frame,
        "value",
        window_size=expected["window_size"],
        threshold=expected["threshold"],
    )
    assert jumps == expected["indices"]


def test_scientific_reference_outlier_indices() -> None:
    expected = _load_json("expected.json")["discontinuity_outliers"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_outliers.csv")
    outliers = detect_outliers(
        frame,
        value_col="value",
        window_size=expected["window_size"],
        threshold=expected["threshold"],
    )
    assert outliers == expected["indices"]


def test_scientific_reference_gap_indices() -> None:
    expected = _load_json("expected.json")["discontinuity_gaps"]
    frame = pd.read_csv(FIXTURE_DIR / "discontinuity_gaps.csv")
    gaps = detect_gaps(
        frame,
        time_col="Time (Seconds)",
        threshold_factor=expected["threshold_factor"],
    )
    assert gaps == expected["indices"]
