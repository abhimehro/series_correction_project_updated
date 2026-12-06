"""Security tests for RIVER_MILE_MAP_PATH containment (CWE-22)."""

import pandas as pd

from scripts import batch_correction as bc


def test_resolve_contained_river_map_path_rejects_escape(tmp_path, monkeypatch):
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    monkeypatch.chdir(base_dir)

    outside = tmp_path / "secret.csv"
    outside.write_text("SENSOR_ID,RIVER_MILE\nS26,54.0\n")

    assert bc._resolve_contained_river_map_path(str(outside)) is None


def test_resolve_contained_river_map_path_rejects_non_string(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert bc._resolve_contained_river_map_path(None) is None


def test_resolve_contained_river_map_path_rejects_null_byte(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert bc._resolve_contained_river_map_path("scripts/river\x00mile.csv") is None


def test_enrich_config_with_contained_river_map(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    map_path = tmp_path / "scripts"
    map_path.mkdir()
    csv_file = map_path / "river_mile_map.csv"
    pd.DataFrame({"SENSOR_ID": ["S26"], "RIVER_MILE": [54.0]}).to_csv(
        csv_file, index=False
    )

    config = {"RIVER_MILE_MAP_PATH": "scripts/river_mile_map.csv"}
    bc._enrich_config_with_river_mappings(config)

    assert config["SENSOR_TO_RIVER"] == {"S26": 54.0}
    assert config["RIVER_TO_SENSORS"] == {54.0: ["S26"]}


def test_enrich_config_skips_escaping_river_map(tmp_path, monkeypatch, caplog):
    base_dir = tmp_path / "app"
    base_dir.mkdir()
    monkeypatch.chdir(base_dir)
    outside = tmp_path / "secret.csv"
    outside.write_text("SENSOR_ID,RIVER_MILE\nS26,54.0\n")

    config = {"RIVER_MILE_MAP_PATH": str(outside)}
    bc._enrich_config_with_river_mappings(config)

    assert "SENSOR_TO_RIVER" not in config
    assert "escapes working directory" in caplog.text
