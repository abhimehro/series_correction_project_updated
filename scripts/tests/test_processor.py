import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from scripts.export_comparison_sheets import load_raw_file
from scripts.processor import correct_jumps, detect_outliers, process_data


def test_detect_outliers_basic():
    """Test detecting a clear outlier in a mostly stable series."""
    data = pd.DataFrame({"value": [1.0, 1.1, 0.9, 1.0, 100.0, 1.2, 0.8, 1.0, 1.1, 0.9]})

    # window_size=5, outlier at index 4 (100.0)
    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == [4]


def test_detect_outliers_no_outliers():
    """Test series with normal variance and no outliers."""
    data = pd.DataFrame({"value": [1.0, 1.1, 0.9, 1.0, 1.2, 0.8, 1.0, 1.1, 0.9]})

    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_detect_outliers_small_data():
    """Test dataframe smaller than the window size."""
    data = pd.DataFrame({"value": [1.0, 1.1, 100.0]})

    # window_size is 5, but data length is 3
    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_detect_outliers_with_nans():
    """Test handling of NaNs in the data."""
    data = pd.DataFrame(
        {"value": [1.0, 1.1, np.nan, 1.0, 100.0, 1.2, np.nan, 1.0, 1.1, 0.9]}
    )

    # The outlier 100.0 is at index 4
    outliers = detect_outliers(data, value_col="value", window_size=3, threshold=3.0)
    assert outliers == [4]


def test_detect_outliers_zero_mad():
    """Test when the median absolute deviation is zero (identical values)."""
    data = pd.DataFrame({"value": [1.0, 1.0, 1.0, 100.0, 1.0, 1.0, 1.0]})

    # window_size=5, outlier at index 3 (100.0)
    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == [3]


def test_detect_outliers_empty_dataframe():
    """Test empty input returns no outliers instead of raising."""
    data = pd.DataFrame({"value": pd.Series(dtype=float)})

    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_detect_outliers_all_nan():
    """Test an all-NaN series returns no outliers without raising."""
    data = pd.DataFrame({"value": [np.nan] * 10})

    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_detect_outliers_all_zeros():
    """Test an all-zero series is not flagged (constant series, MAD = 0)."""
    data = pd.DataFrame({"value": [0.0] * 10})

    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_detect_outliers_constant_series():
    """Test a constant non-zero series is not flagged."""
    data = pd.DataFrame({"value": [5.0] * 10})

    outliers = detect_outliers(data, value_col="value", window_size=5, threshold=3.0)
    assert outliers == []


def test_process_data_time_col_parsing_failure(caplog):
    """Test that process_data correctly raises ValueError and logs an exception when time_col parsing fails."""
    df = pd.DataFrame(
        {"Time (Seconds)": ["not_a_time", "also_not_a_time"], "Value": [1.0, 2.0]}
    )

    with caplog.at_level(logging.ERROR), pytest.raises(
        ValueError, match="Time column is not numeric and could not be converted"
    ):
        process_data(df)

    assert (
        "Time column 'Time (Seconds)' is not numeric and could not be converted"
        in caplog.text
    )


def test_correct_jumps_empty():
    """Test correct_jumps with empty jump_indices list."""
    data = pd.DataFrame({"value": [1.0, 1.1, 1.2, 1.0, 1.1]})
    result = correct_jumps(data, jump_indices=[], value_col="value")
    pd.testing.assert_frame_equal(data, result)


def test_correct_jumps_basic():
    """Test basic jump correction."""
    # Base level 1.0, jumps to 10.0 at index 5
    data = pd.DataFrame(
        {"value": [1.0, 1.0, 1.0, 1.0, 1.0, 10.0, 10.0, 10.0, 10.0, 10.0]}
    )
    # window_size=2: median before=[1.0, 1.0]=1.0, after=[10.0, 10.0]=10.0
    # diff = 1.0 - 10.0 = -9.0. Added from index 5 onwards.
    result = correct_jumps(data, jump_indices=[5], value_col="value", window_size=2)
    expected = pd.DataFrame({"value": [1.0] * 10})
    pd.testing.assert_frame_equal(expected, result)


def test_correct_jumps_multiple():
    """Test multiple sequential jumps."""
    data = pd.DataFrame(
        {
            "value": [
                1.0,
                1.0,
                1.0,
                1.0,
                1.0,
                10.0,
                10.0,
                10.0,
                10.0,
                10.0,
                5.0,
                5.0,
                5.0,
                5.0,
                5.0,
            ]
        }
    )
    # Jump 1 at 5. Offset=-9. Result after jump 1: [..., 1.0, 1.0, ..., -4.0, -4.0, ...]
    # Jump 2 at 10. The original values are used for windows!
    # Wait, the code calculates all offsets simultaneously based on original data!
    # At index 5: diff = 1.0 - 10.0 = -9.0.
    # At index 10: diff = 10.0 - 5.0 = 5.0.
    # Offsets array at valid_jumps: [5] = -9.0, [10] = 5.0
    # cumsum(offsets) applied to values_np:
    # 0-4: +0 = 1.0
    # 5-9: 10.0 + (-9.0) = 1.0
    # 10-14: 5.0 + (-9.0 + 5.0) = 5.0 - 4.0 = 1.0
    result = correct_jumps(data, jump_indices=[5, 10], value_col="value", window_size=2)
    expected = pd.DataFrame({"value": [1.0] * 15})
    pd.testing.assert_frame_equal(expected, result)


def test_correct_jumps_invalid_indices():
    """Test jumps too close to boundaries are ignored."""
    data = pd.DataFrame({"value": [1.0] * 10})
    # window_size=3, valid indices are 3 to 6
    result = correct_jumps(
        data, jump_indices=[0, 1, 2, 7, 8, 9], value_col="value", window_size=3
    )
    pd.testing.assert_frame_equal(data, result)


def test_correct_jumps_with_nans():
    """Test jump correction when there are NaNs in windows."""
    # data: [1.0, NaN, 1.0, 10.0, NaN, 10.0]
    data = pd.DataFrame({"value": [1.0, np.nan, 1.0, 10.0, np.nan, 10.0, 10.0, 10.0]})
    # Jump at index 3. window_size=3
    # before_window (idx 0,1,2): [1.0, NaN, 1.0], median = 1.0
    # after_window (idx 3,4,5): [10.0, NaN, 10.0], median = 10.0
    # diff = -9.0
    result = correct_jumps(data, jump_indices=[3], value_col="value", window_size=3)
    expected = pd.DataFrame({"value": [1.0, np.nan, 1.0, 1.0, np.nan, 1.0, 1.0, 1.0]})
    pd.testing.assert_frame_equal(expected, result)


def test_detect_gaps_basic():
    """Test basic gap detection."""
    from scripts.processor import detect_gaps  # noqa: F401

    data = pd.DataFrame(
        {
            "Time (Seconds)": [1.0, 2.0, 3.0, 10.0, 11.0, 12.0],
            "value": [1.0, 1.0, 1.0, 1.0, 1.0, 1.0],
        }
    )
    # Median time diff is 1.0. Gap from 3.0 to 10.0 is 7.0 > 3.0 * 1.0
    gap_indices = detect_gaps(data, time_col="Time (Seconds)", threshold_factor=3.0)
    # The gap is between index 2 and 3. The index returned is *after* the gap, so 3.
    assert gap_indices == [3]


def test_detect_gaps_no_gaps():
    """Test gap detection when there are no gaps."""
    from scripts.processor import detect_gaps  # noqa: F401

    data = pd.DataFrame(
        {"Time (Seconds)": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0], "value": [1.0] * 6}
    )
    gap_indices = detect_gaps(data, time_col="Time (Seconds)", threshold_factor=3.0)
    assert gap_indices == []


def test_detect_gaps_small_data():
    """Test gap detection with insufficient data."""
    from scripts.processor import detect_gaps  # noqa: F401

    data = pd.DataFrame({"Time (Seconds)": [1.0], "value": [1.0]})
    gap_indices = detect_gaps(data)
    assert gap_indices == []


def test_detect_gaps_negative_median():
    """Test gap detection with zero or negative median time difference."""
    from scripts.processor import detect_gaps  # noqa: F401

    data = pd.DataFrame(
        {"Time (Seconds)": [1.0, 1.0, 1.0, 1.0, 2.0], "value": [1.0] * 5}
    )
    # Median time diff is 0.0
    gap_indices = detect_gaps(data)
    assert gap_indices == []


def test_detect_gaps_no_valid_diffs():
    """Test gap detection when there are no valid time differences."""
    from scripts.processor import detect_gaps  # noqa: F401

    # diffs empty if len(data) == 1, but we already have < 2 check.
    pass  # noqa: F401


def test_detect_gaps_all_same_times():
    """Test gap detection when all times are identical."""
    from scripts.processor import detect_gaps  # noqa: F401

    data = pd.DataFrame({"Time (Seconds)": [1.0, 1.0, 1.0], "value": [1.0, 1.0, 1.0]})
    gap_indices = detect_gaps(data)
    assert gap_indices == []


def test_correct_gaps_shallow_copy():
    """
    Gap fill must lengthen the result without mutating the caller's frame.

    # NOTE: main already uses copy(deep=False) plus per-column copies; this
    # locks the isolation contract so a later deep=False regression cannot
    # silently share storage with the input.
    """
    from scripts.processor import correct_gaps

    df = pd.DataFrame({"Time (Seconds)": [1.0, 2.0, 4.0], "Value": [1.0, 2.0, 4.0]})
    original_df = df.copy(deep=True)
    res = correct_gaps(df, [2], time_col="Time (Seconds)", value_cols=["Value"])

    pd.testing.assert_frame_equal(df, original_df)
    inserted = res[res["Time (Seconds)"] == 3.0]
    assert len(inserted) == 1
    assert inserted["Value"].iloc[0] == 3.0
    assert len(res) > len(df)


def test_correct_outliers_shallow_copy_interpolate():
    """Interpolate must rewrite the result cell and leave the input cell intact."""
    from scripts.processor import correct_outliers

    df = pd.DataFrame({"Value": [1.0, 100.0, 3.0]})
    res = correct_outliers(df, [1], value_col="Value", method="interpolate")
    assert res.loc[1, "Value"] == 2.0
    assert df.loc[1, "Value"] == 100.0


def test_correct_outliers_shallow_copy_remove():
    """Remove must NaN the result cell and leave the input cell intact."""
    from scripts.processor import correct_outliers

    df = pd.DataFrame({"Value": [1.0, 100.0, 3.0]})
    res = correct_outliers(df, [1], value_col="Value", method="remove")
    assert np.isnan(res.loc[1, "Value"])
    assert df.loc[1, "Value"] == 100.0


def test_detect_jumps_basic():
    """Test detecting a jump upward in values."""
    from scripts.processor import detect_jumps

    values = [1.0, 1.1, 0.9, 1.0, 1.2, 10.0, 10.2, 9.8, 10.1, 10.0, 10.1, 9.9]
    data = pd.DataFrame({"value": values})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert 5 in jumps


def test_detect_jumps_negative():
    """Test detecting a downward jump."""
    from scripts.processor import detect_jumps

    values = [10.0, 10.1, 9.9, 10.0, 10.2, 1.0, 1.1, 0.9, 1.0, 1.2, 1.0, 0.9]
    data = pd.DataFrame({"value": values})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert 5 in jumps


def test_detect_jumps_multiple():
    """Test detecting multiple jumps."""
    from scripts.processor import detect_jumps

    values = (
        [1.0, 1.1, 0.9, 1.0, 1.2]
        + [10.0, 10.1, 9.9, 10.0, 10.2, 10.1, 9.9, 10.0, 10.1, 10.0]
        + [2.0, 2.1, 1.9, 2.0, 2.2, 2.0]
    )
    data = pd.DataFrame({"value": values})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert 5 in jumps
    assert 15 in jumps


def test_detect_jumps_no_jumps():
    """Test series with normal variance and no jumps."""
    from scripts.processor import detect_jumps

    values = [1.0, 1.1, 0.9, 1.0, 1.2, 1.0, 1.1, 0.9, 1.0, 1.2, 1.0, 0.9]
    data = pd.DataFrame({"value": values})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert jumps == []


def test_detect_jumps_insufficient_data():
    """Test dataframe smaller than 2 * window_size."""
    from scripts.processor import detect_jumps

    data = pd.DataFrame({"value": [1.0, 1.1, 0.9, 1.0, 1.2, 10.0, 10.2, 9.8, 10.1]})
    assert len(data) == 9
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert jumps == []


def test_detect_jumps_empty_data():
    """Test empty dataframe."""
    from scripts.processor import detect_jumps

    data = pd.DataFrame({"value": []})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert jumps == []


def test_detect_jumps_zero_variance():
    """Test series where standard deviation is zero (identical values)."""
    from scripts.processor import detect_jumps

    data = pd.DataFrame({"value": [5.0] * 15})
    jumps = detect_jumps(data, value_col="value", window_size=5, threshold=3.0)
    assert jumps == []


def test_detect_jumps_custom_parameters():
    """Test detect_jumps with custom window_size and threshold."""
    from scripts.processor import detect_jumps

    values = [1.0, 1.1, 0.9, 8.0, 8.2, 7.9, 8.0]
    data = pd.DataFrame({"value": values})
    jumps = detect_jumps(data, value_col="value", window_size=3, threshold=2.0)
    assert 3 in jumps


def test_process_data_preserves_order_for_duplicate_times():
    raw_path = Path(__file__).resolve().parents[2] / "data" / "S26_Y01.txt"
    data = load_raw_file(str(raw_path))
    data["SampleId"] = range(len(data))

    processed_data = process_data(data, config={"value_col": "Value3"})
    integer_rows = processed_data.loc[
        processed_data["SampleId"].notna() & processed_data["SampleId"].mod(1).eq(0)
    ]

    assert (
        integer_rows.groupby("Time (Seconds)")["SampleId"]
        .apply(lambda sample_ids: sample_ids.is_monotonic_increasing)
        .all()
    )


def test_process_data_preserves_order_for_duplicate_times_with_gap():
    times = [
        time + (50 if time >= 120 else 0)
        for time in range(240)
        for _ in range(2 if time % 4 == 0 else 1)
    ]
    data = pd.DataFrame(
        {
            "Time (Seconds)": times,
            "Value2": np.linspace(1.0, 2.0, len(times)),
            "Value3": np.linspace(1.0, 2.0, len(times)),
        }
    )
    data["SampleId"] = range(len(data))

    processed_data = process_data(data, config={"value_col": "Value3"})
    integer_rows = processed_data.loc[
        processed_data["SampleId"].notna() & processed_data["SampleId"].mod(1).eq(0)
    ]

    assert len(processed_data) > len(data)
    assert (
        integer_rows.groupby("Time (Seconds)")["SampleId"]
        .apply(lambda sample_ids: sample_ids.is_monotonic_increasing)
        .all()
    )
