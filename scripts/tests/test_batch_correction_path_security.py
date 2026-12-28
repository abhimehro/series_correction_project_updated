"""Security tests for RIVER_MILE_MAP_PATH containment (CWE-22)."""

import pandas as pd

from scripts import batch_correction as bc


def test_river_map_escape(tmp_path, monkeypatch):
    """Reject river-map paths outside the working directory."""
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    monkeypatch.chdir(base_dir)

    outside = tmp_path / "secret.csv"
    outside.write_text("SENSOR_ID,RIVER_MILE\nS26,54.0\n")

    # pylint: disable=protected-access
    assert bc._safe_rm_map_path(str(outside)) is None


def test_river_map_non_string(tmp_path, monkeypatch):
    """Reject non-string river-map path values without aborting."""
    monkeypatch.chdir(tmp_path)
    # pylint: disable=protected-access
    assert bc._safe_rm_map_path(None) is None


def test_river_map_null_byte(tmp_path, monkeypatch):
    """Reject null-byte river-map paths without aborting."""
    monkeypatch.chdir(tmp_path)
    # pylint: disable=protected-access
    assert bc._safe_rm_map_path("scripts/river\x00mile.csv") is None


def test_river_map_enrich_ok(tmp_path, monkeypatch):
    """Enrich config when the river-map path stays inside cwd."""
    monkeypatch.chdir(tmp_path)
    map_path = tmp_path / "scripts"
    map_path.mkdir()
    csv_file = map_path / "river_mile_map.csv"
    pd.DataFrame({"SENSOR_ID": ["S26"], "RIVER_MILE": [54.0]}).to_csv(
        csv_file, index=False
    )

    config = {"RIVER_MILE_MAP_PATH": "scripts/river_mile_map.csv"}
    # pylint: disable=protected-access
    bc._enrich_config_with_river_mappings(config)

    assert config["SENSOR_TO_RIVER"] == {"S26": 54.0}
    assert config["RIVER_TO_SENSORS"] == {54.0: ["S26"]}


def test_river_map_enrich_skip(tmp_path, monkeypatch, caplog):
    """Skip enrichment when the river-map path escapes cwd."""
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    monkeypatch.chdir(base_dir)
    outside = tmp_path / "secret.csv"
    outside.write_text("SENSOR_ID,RIVER_MILE\nS26,54.0\n")

    config = {"RIVER_MILE_MAP_PATH": str(outside)}
    # pylint: disable=protected-access
    bc._enrich_config_with_river_mappings(config)

    assert "SENSOR_TO_RIVER" not in config
    assert "escapes working directory" in caplog.text
