import logging
import os
import re
import sys

import numpy as np
import pandas as pd

from scripts.spreadsheet_safety import write_csv_safely

logger = logging.getLogger(__name__)
BOUNDARY_WINDOW = 5


class OutlierLoadError(Exception):
    """Raised when the outlier CSV cannot be loaded or lacks required columns."""


# Paths are anchored to the repository root so normal runs from the project
# root stay inside the containment boundary (CWE-22).
_PROJECT_ROOT = os.path.realpath(os.path.join(os.path.dirname(__file__), ".."))
DATA_DIR = os.path.join(_PROJECT_ROOT, "data")
CORRECTED_OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "corrected_output_refined_shift")
CORRECTION_LOG_PATH = os.path.join(
    _PROJECT_ROOT, "correction_log_refined_shift.csv"
)
YTY_DIFF_CSV_PATH = os.path.join(
    _PROJECT_ROOT,
    "Seatek_Analysis_Summary.xlsx - Year-to-Year Differences.csv",
)


def _validate_contained_path(path, base_dir=None):
    """Reject paths that escape base_dir before any filesystem probe (CWE-22)."""
    # SECURITY: contain reads/writes to an explicit root; no temp-dir allowlist.
    # Defaults to the repository root; tests pass an explicit temporary base_dir.
    root = os.path.realpath(_PROJECT_ROOT if base_dir is None else base_dir)
    resolved = os.path.realpath(path)
    try:
        contained = os.path.commonpath([root, resolved]) == root
    except ValueError:
        # Cross-drive / incomparable roots are treated as not contained.
        contained = False
    if not contained:
        raise ValueError("Path traversal detected")
    return resolved


def valid_readings(series):
    # ⚡ Bolt: Vectorize non-zero average calculation by extracting NumPy float array
    # and boolean indexing instead of chained Pandas pd.to_numeric().dropna() and filtering.
    if pd.api.types.is_numeric_dtype(series):
        arr = series.to_numpy(dtype=float)
    else:
        arr = pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)

    return arr[~np.isnan(arr) & (arr != 0)]


def boundary_readings(series, from_end, count=BOUNDARY_WINDOW):
    valid = valid_readings(series)
    if count <= 0:
        return valid[:0]
    return valid[-count:] if from_end else valid[:count]


def calculate_non_zero_average(series):
    """Return the mean of valid readings, or None when there are none."""
    valid = valid_readings(series)
    if len(valid) == 0:
        return None
    return float(valid.mean())


def find_sensor_columns(columns):
    return [
        col
        for col in columns
        if col.startswith("Sensor ") and col[len("Sensor ") :].isdigit()
    ]


def _read_outlier_csv(csv_path, display_path=None):
    """Read the outlier CSV and normalize file-loading errors."""
    shown_path = display_path if display_path is not None else csv_path
    try:
        return pd.read_csv(csv_path)
    except FileNotFoundError as exc:
        print(f"Error: The file '{shown_path}' was not found.")
        raise OutlierLoadError(
            f"Error: The file '{shown_path}' was not found."
        ) from exc
    except Exception as exc:
        logging.exception(
            "An unexpected error occurred while loading outliers from %s", shown_path
        )
        print("An unexpected error occurred while loading outliers.")
        raise OutlierLoadError(
            "An unexpected error occurred while loading outliers."
        ) from exc


def _require_outlier_columns(outlier_df, csv_path):
    """Check for required sensor and year-pair columns."""
    actual_cols = outlier_df.columns.tolist()
    sensor_cols = find_sensor_columns(actual_cols)

    if not sensor_cols:
        message = f"Error: No sensor columns found in {csv_path}."
        print(message)
        raise OutlierLoadError(message)

    if "Year_Pair" not in actual_cols:
        message = f"Error: 'Year_Pair' column not found in {csv_path}."
        print(message)
        raise OutlierLoadError(message)

    return sensor_cols


def _filter_outliers(outlier_df, sensor_cols):
    """Melt the input and retain year-to-year outliers."""
    df_melted = outlier_df.melt(
        id_vars=["Year_Pair"],
        value_vars=sensor_cols,
        var_name="Sensor",
        value_name="Difference",
    )

    # NaN.abs() is NaN and NaN >= 0.1 is False, so NaN rows are already
    # excluded by the abs() filter; no separate dropna is needed.
    outliers_df = df_melted[df_melted["Difference"].abs() >= 0.1].copy()

    if outliers_df.empty:
        print("No outliers (|Difference| >= 0.1) found.")
    else:
        print(f"Successfully loaded {len(outliers_df)} outliers.")

    return outliers_df


def load_identified_outliers(csv_path, base_dir=None):
    """Loads and melts the year-to-year differences CSV to identify outliers."""
    safe_csv_path = _validate_contained_path(csv_path, base_dir=base_dir)
    df_yty_diff = _read_outlier_csv(safe_csv_path, display_path=csv_path)
    sensor_cols = _require_outlier_columns(df_yty_diff, csv_path)
    return _filter_outliers(df_yty_diff, sensor_cols)


def _is_raw_series_file(file_name):
    return file_name.startswith("S") and "_Y" in file_name and file_name.endswith(".txt")


def build_raw_file_map(data_dir, base_dir=None):
    """Creates a mapping of series and year number to raw data file paths."""
    safe_data_dir = _validate_contained_path(data_dir, base_dir=base_dir)
    raw_file_map = {}
    file_pattern = re.compile(r"(S\d+)_Y(\d+)\.txt")
    for file_name in os.listdir(safe_data_dir):
        if not _is_raw_series_file(file_name):
            continue
        file_match = file_pattern.match(file_name)
        if not file_match:
            continue
        series_id = file_match.group(1)
        year_num = int(file_match.group(2))
        if series_id not in raw_file_map:
            raw_file_map[series_id] = {}
        raw_file_map[series_id][year_num] = os.path.join(safe_data_dir, file_name)
    return raw_file_map


def _iter_unique_file_paths(raw_file_map):
    """Yield each unique file path from raw_file_map."""
    seen = set()
    for year_files in raw_file_map.values():
        for file_path in year_files.values():
            if file_path not in seen:
                seen.add(file_path)
                yield file_path


def _read_raw_dataframe(file_path):
    """Read one raw file; log unexpected errors without exposing stack to stdout."""
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            return pd.read_csv(f, header=None, sep=r"\s+")
    except Exception:
        # SECURITY: preserve observability via logger.exception; keep stdout generic.
        logger.exception("Failed to load raw data file %s", file_path)
        return None


def load_raw_dataframes(raw_file_map):
    """Loads each raw file once so corrections to the same file are preserved."""
    dataframes = {}
    for file_path in _iter_unique_file_paths(raw_file_map):
        dataframe = _read_raw_dataframe(file_path)
        if dataframe is not None:
            dataframes[file_path] = dataframe
    return dataframes


_YEAR_PAIR_REGEX = re.compile(r"(\d+) \(Y(\d+)\) to (\d+) \(Y(\d+)\)")


def parse_year_pair(year_pair_str):
    """Parses the Year_Pair string into previous and next year numbers."""
    if not isinstance(year_pair_str, str):
        return None

    pair_match = _YEAR_PAIR_REGEX.match(year_pair_str)
    if not pair_match:
        return None

    y1_full, y1_yy, y2_full, y2_yy = map(int, pair_match.groups())

    if y1_full < y2_full:
        return y1_yy, y2_yy

    return y2_yy, y1_yy


def parse_sensor_index(sensor_name):
    if not isinstance(sensor_name, str):
        return None

    try:
        sensor_idx = int(sensor_name.replace("Sensor ", "")) - 1
    except ValueError:
        return None

    if not 0 <= sensor_idx < 32:
        return None

    return sensor_idx


def find_year_files(raw_file_map, prev_yy, next_yy, sorted_series_ids=None):
    # Preserve deterministic series preference (S26 before S27) regardless of
    # filesystem/os.listdir ordering.
    if sorted_series_ids is None:
        sorted_series_ids = sorted(raw_file_map)
    for series_id in sorted_series_ids:
        year_files = raw_file_map.get(series_id, {})
        if prev_yy in year_files and next_yy in year_files:
            return series_id, year_files[prev_yy], year_files[next_yy]

    return None, None, None


def has_sensor_window(df_prev, df_next, sensor_idx):
    return (
        len(df_prev) >= 5
        and len(df_next) >= 5
        and df_prev.shape[1] > sensor_idx
        and df_next.shape[1] > sensor_idx
    )


def output_file_name(input_file):
    return os.path.basename(input_file).replace(".txt", "_refined_corrected.csv")


def _calculate_and_apply_shift(dfs, metadata, outlier_data):
    df_prev, df_next = dfs
    sensor_idx, next_file, series_id = metadata
    outlier_info, parsed_years = outlier_data

    year_pair_str, sensor_name, orig_diff = outlier_info
    prev_yy, next_yy = parsed_years

    if not has_sensor_window(df_prev, df_next, sensor_idx):
        return _skipped_record(
            outlier_info,
            series_id,
            "Insufficient rows/columns for sensor window",
        )

    prev_window = boundary_readings(df_prev.iloc[:, sensor_idx], from_end=True)
    next_window = boundary_readings(df_next.iloc[:, sensor_idx], from_end=False)
    if len(prev_window) < BOUNDARY_WINDOW or len(next_window) < BOUNDARY_WINDOW:
        return _skipped_record(
            outlier_info,
            series_id,
            f"Insufficient valid readings for sensor window "
            f"(Y{prev_yy:02d} tail: {len(prev_window)}, "
            f"Y{next_yy:02d} head: {len(next_window)}; "
            f"need {BOUNDARY_WINDOW})",
        )

    shift = float(prev_window.mean() - next_window.mean())

    col = pd.to_numeric(df_next[sensor_idx], errors="coerce")
    valid = col.notna() & (col != 0)
    df_next[sensor_idx] = col.mask(valid, col + shift)
    output_name = output_file_name(next_file)

    return {
        "Series": series_id,
        "Year_Pair_Outlier": year_pair_str,
        "Sensor": sensor_name,
        "Original_Difference_Summary": orig_diff,
        "Calculated_Level_Shift": shift,
        "Cells_Shifted": int(valid.sum()),
        "Cells_Skipped_Missing": int((~valid).sum()),
        "Correction_Type": "Level Shift",
        "File_Corrected": output_name,
        "Rationale": f"Aligned Y{next_yy:02d} head with Y{prev_yy:02d} tail.",
        "Status": "Applied",
    }


def _skipped_record(outlier_info, series_id, reason):
    """Build a correction-log record for a skipped outlier."""
    year_pair_str, sensor_name, orig_diff = outlier_info
    logger.warning("Skipped outlier %s, %s: %s", year_pair_str, sensor_name, reason)
    return {
        "Series": series_id or "",
        "Year_Pair_Outlier": year_pair_str,
        "Sensor": sensor_name,
        "Original_Difference_Summary": orig_diff,
        "Calculated_Level_Shift": None,
        "Correction_Type": None,
        "File_Corrected": None,
        "Rationale": reason,
        "Status": "Skipped",
    }


def apply_level_shift_correction(
    outlier_info, raw_file_map, raw_dataframes, sorted_series_ids=None
):
    """Calculates and applies level shift correction for a single outlier."""

    year_pair_str, sensor_name, orig_diff = outlier_info
    parsed_years = parse_year_pair(year_pair_str)
    if not parsed_years:
        return _skipped_record(outlier_info, None, "Unparseable Year_Pair")

    sensor_idx = parse_sensor_index(sensor_name)
    if sensor_idx is None:
        return _skipped_record(outlier_info, None, "Invalid sensor name")

    prev_yy, next_yy = parsed_years
    series_id, prev_file, next_file = find_year_files(
        raw_file_map, prev_yy, next_yy, sorted_series_ids
    )

    if not series_id:
        return _skipped_record(
            outlier_info,
            None,
            f"No raw files found for Y{prev_yy:02d}/Y{next_yy:02d}",
        )

    try:
        if prev_file not in raw_dataframes or next_file not in raw_dataframes:
            return _skipped_record(
                outlier_info,
                series_id,
                "Raw dataframe missing after load failure",
            )
        df_prev = raw_dataframes[prev_file]
        df_next = raw_dataframes[next_file]

        return _calculate_and_apply_shift(
            (df_prev, df_next),
            (sensor_idx, next_file, series_id),
            (outlier_info, parsed_years),
        )

    except Exception:
        logging.exception(
            "An unexpected error occurred while processing outlier %s, %s",
            year_pair_str,
            sensor_name,
        )
        print(
            f"An unexpected error occurred while processing outlier {year_pair_str}, {sensor_name}."
        )
        return _skipped_record(
            outlier_info,
            series_id,
            "Unexpected error during level shift calculation",
        )


def save_corrected_files(applied_corrections, raw_file_map, raw_dataframes, output_dir):
    """Writes corrected dataframes referenced by applied records only."""
    corrected_names = {
        correction["File_Corrected"]
        for correction in applied_corrections
        if correction is not None and correction.get("File_Corrected")
    }
    for year_files in raw_file_map.values():
        for file_path in year_files.values():
            name = output_file_name(file_path)
            if name in corrected_names:
                output_path = os.path.join(output_dir, name)
                write_csv_safely(
                    raw_dataframes[file_path], output_path, index=False, header=False
                )


def _apply_corrections(outliers_df, raw_file_map, raw_dataframes):
    sorted_series_ids = sorted(raw_file_map)
    records = []
    for year_pair, sensor, diff in zip(
        outliers_df["Year_Pair"].to_numpy(),
        outliers_df["Sensor"].to_numpy(),
        outliers_df["Difference"].to_numpy(),
    ):
        result = apply_level_shift_correction(
            (year_pair, sensor, diff), raw_file_map, raw_dataframes, sorted_series_ids
        )
        records.append(result)
    return records


def main():
    try:
        outliers_df = load_identified_outliers(YTY_DIFF_CSV_PATH)
    except OutlierLoadError:
        print("Aborting: outlier data could not be loaded.", file=sys.stderr)
        return 1

    if outliers_df.empty:
        return 0

    os.makedirs(CORRECTED_OUTPUT_DIR, exist_ok=True)
    print("\n--- Applying Refined Level Shift Corrections ---")

    raw_file_map = build_raw_file_map(DATA_DIR)
    raw_dataframes = load_raw_dataframes(raw_file_map)
    records = _apply_corrections(outliers_df, raw_file_map, raw_dataframes)
    applied = [record for record in records if record["Status"] == "Applied"]
    skipped = [record for record in records if record["Status"] != "Applied"]

    if applied:
        save_corrected_files(
            applied, raw_file_map, raw_dataframes, CORRECTED_OUTPUT_DIR
        )

    if records:
        write_csv_safely(pd.DataFrame(records), CORRECTION_LOG_PATH, index=False)
        print(f"\nCorrection log saved to: {CORRECTION_LOG_PATH}")
    if not applied:
        print("\nNo refined corrections were applied.")

    print(
        f"\nApplied {len(applied)} correction(s); skipped {len(skipped)} of "
        f"{len(records)} outlier(s)."
    )
    print("\n--- Refined Level Shift Corrections Complete ---")
    return 0


if __name__ == "__main__":
    sys.exit(main())
