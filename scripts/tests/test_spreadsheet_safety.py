import csv
import json

import pandas as pd
import pytest
from openpyxl import load_workbook

from scripts import batch_correction, loaders
from scripts.spreadsheet_safety import (
    escape_spreadsheet_formula,
    sanitize_dataframe_for_spreadsheet,
    write_csv_safely,
    write_excel_safely,
)


def test_escape_spreadsheet_formula_prefixes():
    assert escape_spreadsheet_formula('=HYPERLINK("http://example.com")') == (
        '\'=HYPERLINK("http://example.com")'
    )
    assert escape_spreadsheet_formula("+cmd") == "'+cmd"
    assert escape_spreadsheet_formula("-cmd") == "'-cmd"
    assert escape_spreadsheet_formula("@cmd") == "'@cmd"
    assert escape_spreadsheet_formula("\t=SUM(1,2)") == "'\t=SUM(1,2)"
    assert escape_spreadsheet_formula(' =HYPERLINK("x")') == '\' =HYPERLINK("x")'
    assert escape_spreadsheet_formula("safe") == "safe"
    assert escape_spreadsheet_formula(1) == 1


def test_sanitize_dataframe_returns_equivalent_without_object_columns():
    dataframe = pd.DataFrame({"value": [1, 2]})

    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert sanitized is not dataframe
    pd.testing.assert_frame_equal(sanitized, dataframe)


def test_batch_process_escapes_formula_like_raw_cells(tmp_path, monkeypatch):
    batch_correction.load_config_func = loaders.load_config
    monkeypatch.chdir(tmp_path)

    data_dir = tmp_path / "data"
    output_dir = tmp_path / "out"
    data_dir.mkdir()
    output_dir.mkdir()

    payload = '=HYPERLINK("http://attacker.example/collect","click")'
    (data_dir / "S26_Y01.txt").write_text(
        "\n".join(
            [
                "0 10 20",
                f"1 11 {payload}",
                "2 12 22",
                "3 13 23",
                "4 14 24",
                "5 15 25",
                "6 16 26",
                "7 17 27",
                "8 18 28",
                "9 19 29",
            ]
        ),
        encoding="utf-8",
    )
    config_path = tmp_path / "config.json"
    config_path.write_text(
        json.dumps(
            {
                "RAW_DATA_DIR": str(data_dir),
                "SENSOR_TO_RIVER": {"26": 54.0},
                "defaults": {
                    "window_size": 5,
                    "threshold": 100,
                    "gap_threshold_factor": 100,
                    "gap_method": "linear",
                    "outlier_method": "median",
                },
            }
        ),
        encoding="utf-8",
    )

    config = batch_correction.BatchConfig(
        series_selection="26",
        river_miles=[54.0],
        years=(1995, 1995),
        dry_run=False,
        config_path=str(config_path),
        output_dir=str(output_dir),
    )
    batch_correction.batch_process(config)

    workbook = load_workbook(output_dir / "Year_1995 (Y01)_Data.xlsx", data_only=False)
    cell = workbook.active["C2"]
    assert cell.value == "'" + payload
    assert cell.data_type == "s"


def test_sanitize_dataframe_escapes_category_columns():
    import pandas as pd

    dataframe = pd.DataFrame({"value": pd.Categorical(["=1+2", "safe"])})
    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert sanitized["value"].iloc[0] == "'=1+2"
    assert sanitized["value"].iloc[1] == "safe"
    assert isinstance(sanitized["value"].dtype, pd.CategoricalDtype)


# -----------------------------------------------------------------------------
# Expanded cell-encoder unit tests
# -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value,expected",
    [
        ("=SUM(1,1)", "'=SUM(1,1)"),
        ("+1+1", "'+1+1"),
        ("-1+1", "'-1+1"),
        ("@SUM(1,1)", "'@SUM(1,1)"),
        ("\t=SUM(1,1)", "'\t=SUM(1,1)"),
        ("\r\n=SUM(1,1)", "'\r\n=SUM(1,1)"),
        ("  =SUM(1,1)", "'  =SUM(1,1)"),
        ("＝SUM(1,1)", "'＝SUM(1,1)"),
        ("＋1", "'＋1"),
        ("－1", "'－1"),
        ("＠SUM(1,1)", "'＠SUM(1,1)"),
        ("safe", "safe"),
        ("a=b", "a=b"),
        ("'", "'"),
        ("'=already", "'=already"),
        ("  '+cmd", "  '+cmd"),
        ("", ""),
        (1, 1),
        (1.5, 1.5),
        (None, None),
    ],
)
def test_escape_spreadsheet_formula(value, expected):
    assert escape_spreadsheet_formula(value) == expected


def test_escape_spreadsheet_formula_is_idempotent():
    payload = '=HYPERLINK("http://x")'
    once = escape_spreadsheet_formula(payload)
    twice = escape_spreadsheet_formula(once)
    assert once == "'" + payload
    assert twice == once


def test_sanitize_dataframe_does_not_mutate_input():
    dataframe = pd.DataFrame({"value": ["=1"]})
    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert sanitized is not dataframe
    assert dataframe["value"].iloc[0] == "=1"
    assert sanitized["value"].iloc[0] == "'=1"


def test_sanitize_dataframe_escapes_column_and_index_labels():
    dataframe = pd.DataFrame(
        {"=header": ["=cell"]}, index=pd.Index(["=idx"], name="=name")
    )
    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert list(sanitized.columns) == ["'=header"]
    assert list(sanitized.index) == ["'=idx"]
    assert sanitized.index.name == "'=name"


def test_sanitize_dataframe_escapes_multiindex():
    columns = pd.MultiIndex.from_tuples([("=a", "=b"), ("c", "d")])
    index = pd.MultiIndex.from_tuples([("=i", "=j")], names=["=in", "=jn"])
    dataframe = pd.DataFrame([[1, 2]], columns=columns, index=index)
    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert list(sanitized.columns) == [("'=a", "'=b"), ("c", "d")]
    assert list(sanitized.index) == [("'=i", "'=j")]
    assert list(sanitized.index.names) == ["'=in", "'=jn"]


def test_sanitize_dataframe_null_byte_in_cell_raises():
    dataframe = pd.DataFrame({"value": ["a\x00b"]})
    with pytest.raises(ValueError, match="Null byte"):
        sanitize_dataframe_for_spreadsheet(dataframe)


def test_sanitize_dataframe_null_byte_in_column_raises():
    dataframe = pd.DataFrame({"a\x00b": [1]})
    with pytest.raises(ValueError, match="Null byte"):
        sanitize_dataframe_for_spreadsheet(dataframe)


def test_sanitize_dataframe_null_byte_in_index_raises():
    dataframe = pd.DataFrame({"value": [1]}, index=["a\x00b"])
    with pytest.raises(ValueError, match="Null byte"):
        sanitize_dataframe_for_spreadsheet(dataframe)


def test_sanitize_dataframe_categorical_collision_fallback():
    dataframe = pd.DataFrame({"value": pd.Categorical(["=x", "'=x"])})
    sanitized = sanitize_dataframe_for_spreadsheet(dataframe)
    assert sanitized["value"].iloc[0] == "'=x"
    assert sanitized["value"].iloc[1] == "'=x"


def test_write_excel_safely_stores_payload_as_text(tmp_path):
    payloads = [
        "=1+1",
        "+1+1",
        "-1+1",
        "@SUM(1,1)",
        "\t=1+1",
        "\n=1+1",
        "  =1+1",
        "＝1+1",
        "a=b",
    ]
    df = pd.DataFrame({"value": payloads})
    out_path = tmp_path / "out.xlsx"
    write_excel_safely(df, out_path, index=False)

    workbook = load_workbook(out_path, data_only=False)
    for row in workbook.active.iter_rows(min_row=2, max_col=1):
        cell = row[0]
        assert cell.data_type == "s"
        assert not cell.value.startswith(("=", "+", "-", "@"))


def test_write_csv_safely_neutralizes_payloads(tmp_path):
    payloads = [
        "=1+1",
        "+1+1",
        "-1+1",
        "@SUM(1,1)",
        "\t=1+1",
        "  =1+1",
        "＝1+1",
        "a=b",
        'a,b";=1+1',
        "a\nb;=1+1",
    ]
    df = pd.DataFrame({"value": payloads})
    out_path = tmp_path / "out.csv"
    write_csv_safely(df, out_path, index=False)

    with open(out_path, newline="") as f:
        rows = list(csv.reader(f))
    assert rows[0] == ["value"]
    for row in rows[1:]:
        value = row[0]
        # First logical character cannot be a formula initiator.
        assert not value.startswith(("=", "+", "-", "@"))
        # No payload has been split into an additional cell by quoting/escaping.
        assert len(row) == 1


def test_write_excel_safely_rejects_invalid_sheet_name(tmp_path):
    df = pd.DataFrame({"value": [1]})
    with pytest.raises(ValueError, match="sheet_name"):
        write_excel_safely(df, tmp_path / "out.xlsx", sheet_name="bad[name]")


def test_write_excel_safely_sanitizes_custom_header_and_index_label(tmp_path):
    df = pd.DataFrame({"a": ["=1"]})
    out_path = tmp_path / "out.xlsx"
    write_excel_safely(df, out_path, header=["=header"], index_label="=idx")
    workbook = load_workbook(out_path, data_only=False)
    # Default index=True: index label goes in column A, header in column B.
    assert workbook.active["A1"].value == "'=idx"
    assert workbook.active["B1"].value == "'=header"


def test_write_csv_safely_sanitizes_custom_header_and_index_label():
    df = pd.DataFrame({"a": ["=1"]}, index=["=row"])
    output = write_csv_safely(df, index=True, header=["=header"], index_label="=idx")
    header_line = output.strip().split("\n")[0]
    assert header_line == "'=idx,'=header"
    data_line = output.strip().split("\n")[1]
    assert data_line.startswith("'=row,'=1")


# -----------------------------------------------------------------------------
# River-mile map fallback (#499 recovery; #576, #597)
# -----------------------------------------------------------------------------


def _write_series_files(data_dir):
    data_dir.mkdir()
    for name in ("S26_Y01.txt", "S27_Y01.txt"):
        (data_dir / name).write_text("0 1\n1 2\n", encoding="utf-8")


def _load_config_file(tmp_path, monkeypatch, payload):
    monkeypatch.setattr(batch_correction, "load_config_func", loaders.load_config)
    monkeypatch.chdir(tmp_path)
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(payload), encoding="utf-8")
    # pylint: disable=protected-access
    return batch_correction._load_and_enrich_config(str(config_path))


def test_packaged_map_is_fallback_when_nothing_configured(tmp_path, monkeypatch):
    config = _load_config_file(tmp_path, monkeypatch, {})

    assert config["SENSOR_TO_RIVER"]["1"] == 54.0
    # RIVER_TO_SENSORS is rebuilt from the loaded sensor map.
    assert config["RIVER_TO_SENSORS"]["54.0"] == [1, 2]
    assert config["RIVER_TO_SENSORS"]["17.0"] == [25, 26, 27]
    # pylint: disable=protected-access
    assert (
        config[batch_correction._RIVER_MAP_SOURCE_KEY]
        == batch_correction._PACKAGED_MAP_SOURCE
    )


def test_packaged_map_never_overrides_inline_sensor_map(tmp_path, monkeypatch):
    inline = {"26": 54.0, "27": 53.0}
    config = _load_config_file(tmp_path, monkeypatch, {"SENSOR_TO_RIVER": inline})

    assert config["SENSOR_TO_RIVER"] == inline
    assert "RIVER_TO_SENSORS" not in config
    # pylint: disable=protected-access
    assert batch_correction._RIVER_MAP_SOURCE_KEY not in config


@pytest.mark.parametrize("configured_path", ["", "missing_map.json"])
def test_configured_map_path_disables_fallback(tmp_path, monkeypatch, configured_path):
    config = _load_config_file(
        tmp_path, monkeypatch, {"RIVER_MILE_MAP_PATH": configured_path}
    )

    assert "SENSOR_TO_RIVER" not in config
    assert "RIVER_TO_SENSORS" not in config


def test_configured_json_map_refreshes_river_to_sensors(tmp_path, monkeypatch):
    (tmp_path / "custom.JSON").write_text(
        json.dumps({"SENSOR_TO_RIVER": {"26": "54.0", "27": 53}}), encoding="utf-8"
    )
    config = _load_config_file(
        tmp_path,
        monkeypatch,
        {
            "RIVER_MILE_MAP_PATH": "custom.JSON",
            "SENSOR_TO_RIVER": {"3": 51.9},
            "RIVER_TO_SENSORS": {"51.9": [3]},
        },
    )

    assert config["SENSOR_TO_RIVER"] == {"26": "54.0", "27": 53}
    assert config["RIVER_TO_SENSORS"] == {"54.0": [26], "53.0": [27]}
    # pylint: disable=protected-access
    assert batch_correction._RIVER_MAP_SOURCE_KEY not in config


@pytest.mark.parametrize(
    "content",
    [
        b"{not json",
        b"\xff\xfe\x00bad",
        b"[]",
        b"{}",
        b'{"SENSOR_TO_RIVER": {}}',
        b'{"SENSOR_TO_RIVER": {"x": 54.0}}',
        b'{"SENSOR_TO_RIVER": {"1": true}}',
        b'{"SENSOR_TO_RIVER": {"1": "NaN"}}',
    ],
)
def test_malformed_json_map_raises_processing_error(tmp_path, monkeypatch, content):
    (tmp_path / "map.json").write_bytes(content)
    original = {"3": 51.9}
    monkeypatch.chdir(tmp_path)
    config = {"RIVER_MILE_MAP_PATH": "map.json", "SENSOR_TO_RIVER": original}

    with pytest.raises(batch_correction.ProcessingError):
        # pylint: disable=protected-access
        batch_correction._enrich_config_with_river_mappings(config)

    assert config["SENSOR_TO_RIVER"] is original


def test_unreadable_json_map_raises_processing_error(tmp_path, monkeypatch):
    (tmp_path / "map.json").write_text("{}", encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    def deny(*_args, **_kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr("builtins.open", deny)
    with pytest.raises(batch_correction.ProcessingError, match="unreadable"):
        # pylint: disable=protected-access
        batch_correction._enrich_config_with_river_mappings(
            {"RIVER_MILE_MAP_PATH": "map.json"}
        )


@pytest.mark.parametrize(
    "content",
    [
        "",
        "A,B\n1,2\n",
        "SENSOR_ID,RIVER_MILE\n",
        "SENSOR_ID,RIVER_MILE\n26,unknown\n",
        "SENSOR_ID,RIVER_MILE\n26,54.0\n27,\n",
        "SENSOR_ID,RIVER_MILE\n26,inf\n",
        "SENSOR_ID,RIVER_MILE\n26.5,54.0\n",
        "SENSOR_ID,RIVER_MILE\n26,54.0\n,55.0\n",
    ],
)
def test_malformed_csv_map_raises_processing_error(tmp_path, monkeypatch, content):
    (tmp_path / "map.csv").write_text(content, encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    with pytest.raises(batch_correction.ProcessingError, match="CSV"):
        # pylint: disable=protected-access
        batch_correction._enrich_config_with_river_mappings(
            {"RIVER_MILE_MAP_PATH": "map.csv"}
        )


def test_malformed_packaged_map_raises_processing_error(tmp_path, monkeypatch):
    bad = tmp_path / "river_mile_map.json"
    bad.write_text("{oops", encoding="utf-8")
    monkeypatch.setattr(batch_correction, "_PACKAGED_RIVER_MILE_MAP", str(bad))

    with pytest.raises(batch_correction.ProcessingError):
        # pylint: disable=protected-access
        batch_correction._enrich_config_with_river_mappings({})


@pytest.mark.parametrize("river_miles", [None, [54.0]])
def test_series_all_with_packaged_map_keeps_filename_selection(
    tmp_path, monkeypatch, river_miles
):
    data_dir = tmp_path / "data"
    _write_series_files(data_dir)
    config = _load_config_file(tmp_path, monkeypatch, {"RAW_DATA_DIR": str(data_dir)})
    assert len(config["SENSOR_TO_RIVER"]) == 32

    # pylint: disable=protected-access
    series = batch_correction._determine_series_to_process(
        "all", river_miles, config, str(data_dir)
    )
    assert series == [26, 27]


def test_series_all_with_inline_map_keeps_main_selection(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    _write_series_files(data_dir)
    config = _load_config_file(
        tmp_path,
        monkeypatch,
        {"RAW_DATA_DIR": str(data_dir), "SENSOR_TO_RIVER": {"26": 54.0, "27": 53.0}},
    )

    # pylint: disable=protected-access
    assert batch_correction._determine_series_to_process(
        "all", None, config, str(data_dir)
    ) == [26, 27]
    assert batch_correction._determine_series_to_process(
        "all", [54.0], config, str(data_dir)
    ) == [26]


def test_explicit_bundled_map_path_is_not_used_for_series(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    _write_series_files(data_dir)
    bundled = tmp_path / "scripts" / "river_mile_map.json"
    bundled.parent.mkdir()
    bundled.write_text(
        json.dumps({"SENSOR_TO_RIVER": {"1": 54.0, "2": 54.0, "3": 53.0}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(batch_correction, "_PACKAGED_RIVER_MILE_MAP", str(bundled))
    config = _load_config_file(
        tmp_path,
        monkeypatch,
        {
            "RAW_DATA_DIR": str(data_dir),
            "RIVER_MILE_MAP_PATH": "scripts/river_mile_map.json",
        },
    )
    assert config["SENSOR_TO_RIVER"]["1"] == 54.0

    # pylint: disable=protected-access
    assert batch_correction._determine_series_to_process(
        "all", [54.0, 53.0], config, str(data_dir)
    ) == [26, 27]


def test_csv_map_integral_float_sensor_ids_become_ints(tmp_path, monkeypatch):
    (tmp_path / "map.csv").write_text(
        "SENSOR_ID,RIVER_MILE\n26.0,54.0\n27,55.0\n", encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path)
    config = {"RIVER_MILE_MAP_PATH": "map.csv"}

    # pylint: disable=protected-access
    batch_correction._enrich_config_with_river_mappings(config)

    assert config["SENSOR_TO_RIVER"] == {26: 54.0, 27: 55.0}
    assert config["RIVER_TO_SENSORS"] == {54.0: [26], 55.0: [27]}


@pytest.mark.parametrize(
    ("sensor_id", "fractional"),
    [
        ("26.5", True),
        (26.5, True),
        ("nan", True),
        (26.0, False),
        ("26", False),
        ("S26", False),
        (True, False),
    ],
)
def test_fractional_csv_sensor_id_detection(sensor_id, fractional):
    # pylint: disable=protected-access
    assert batch_correction._is_fractional_sensor_id(sensor_id) is fractional
