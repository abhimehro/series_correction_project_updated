"""Security tests for scripts/apply_refined_corrections.py (CWE-22, CWE-209)."""

import os
from unittest.mock import patch

import pandas as pd
import pytest

from scripts.apply_refined_corrections import (
    OutlierLoadError,
    build_raw_file_map,
    load_identified_outliers,
)


@patch("scripts.apply_refined_corrections.pd.read_csv")
@patch("scripts.apply_refined_corrections.logging.exception")
def test_load_identified_outliers_generic_exception_logs_exception(
    mock_log_exception, mock_read_csv, capsys
):
    """Verify that a generic exception during outlier loading triggers logging.exception."""
    mock_read_csv.side_effect = RuntimeError("Database read failure")

    with pytest.raises(OutlierLoadError) as raised:
        load_identified_outliers("dummy_path.csv")

    assert "Database read failure" not in str(raised.value)
    assert isinstance(raised.value.__cause__, RuntimeError)
    mock_log_exception.assert_called_once()
    assert "dummy_path.csv" in mock_log_exception.call_args[0][1]

    captured = capsys.readouterr()
    assert "An unexpected error occurred while loading outliers." in captured.out
    assert "RuntimeError" not in captured.out
    assert "Database read failure" not in captured.out


def test_outlier_csv_path_escape(tmp_path):
    """Reject outlier CSV paths that escape the allowed base directory."""
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    outside = tmp_path / "secret.csv"
    outside.write_text("Year_Pair,Sensor 1\n1995 (Y01) to 1996 (Y02),0.5\n")

    with pytest.raises(ValueError, match="Path traversal detected"):
        load_identified_outliers(str(outside), base_dir=str(base_dir))


def test_raw_map_path_escape(tmp_path):
    """Reject data_dir paths that escape the allowed base directory."""
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()

    with pytest.raises(ValueError, match="Path traversal detected"):
        build_raw_file_map(str(outside), base_dir=str(base_dir))


def test_outlier_csv_path_ok(tmp_path):
    """Allow outlier CSV reads that stay inside the allowed base directory."""
    csv_file = tmp_path / "outliers.csv"
    pd.DataFrame(
        {"Year_Pair": ["1995 (Y01) to 1996 (Y02)"], "Sensor 1": [0.5]}
    ).to_csv(csv_file, index=False)

    outliers = load_identified_outliers(str(csv_file), base_dir=str(tmp_path))
    assert len(outliers) == 1


def test_raw_map_path_ok(tmp_path):
    """Allow data_dir listings that stay inside the allowed base directory."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "notes.txt").write_text("ignore\n")
    (data_dir / "S26_Yxx.txt").write_text("bad pattern\n")
    (data_dir / "S26_Y01.txt").write_text("1.0 2.0\n")

    file_map = build_raw_file_map(str(data_dir), base_dir=str(tmp_path))
    assert "S26" in file_map
    assert 1 in file_map["S26"]
    assert os.path.basename(file_map["S26"][1]) == "S26_Y01.txt"


def test_commonpath_value_error_is_traversal(monkeypatch, tmp_path):
    """Treat incomparable roots from commonpath as path traversal."""
    from scripts import apply_refined_corrections as mod

    monkeypatch.setattr(
        mod.os.path, "commonpath", lambda _paths: (_ for _ in ()).throw(ValueError())
    )
    with pytest.raises(ValueError, match="Path traversal detected"):
        mod._validate_contained_path(str(tmp_path / "x.csv"), base_dir=str(tmp_path))
