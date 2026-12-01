# Scientific reference data contract

**Contract ID:** `seatek-scientific-reference`  
**Version:** `1.0.0`

This contract coordinates numerical regression fixtures across the three
independent Seatek research repositories without introducing a shared package
dependency.

| Repository | Owns assertion for |
| --- | --- |
| `Seatek_Analysis` | Sensor summary metrics (`first10`, `last5`, `full`, `within_diff`) |
| `Hydrograph_Versus_Seatek_Sensors_Project` | RM table schema + NAVD88 elevation conversion |
| `series_correction_project_updated` | Jump, outlier, and gap detection indices |

## Fixture location

Every participating repository vendors an identical copy of:

```text
tests/fixtures/scientific-reference/v1/
  manifest.json
  expected.json
  sensor_metrics_series.csv
  rm_navd88.csv
  discontinuity_jumps.csv
  discontinuity_outliers.csv
  discontinuity_gaps.csv
```

`manifest.json` lists fixture files and which repos consume them.
`expected.json` stores golden numerical outputs and tolerances for version
`1.0.0`.

## Schema rules

### Raw / metrics series (`sensor_metrics_series.csv`)

- Headered CSV with `Time`, `Sensor1`, `Sensor2`, …
- Synthetic, deterministic values for metric regression (not production field
  data).
- Zero-valued leading windows may be treated as missing for `first10` /
  `within_diff` (matches Seatek Analysis metric rules).

### River-mile table (`rm_navd88.csv`)

- Required columns: `Time (Seconds)`, `Year`
- Optional columns used by charts / conversion: `Sensor_*`,
  `Hydrograph (Lagged)`
- `Year` is campaign index `1..20` corresponding to calendar years
  `1995..2014`
- Sensor readings in this fixture are millimeter-scale inputs to the NAVD88
  conversion under default constants:
  - `offset_a = 1.9`
  - `offset_b = 0.32`
  - `scale_factor = 400 / 30.48`
  - river-mile `Y_Offset = 10.5` for RM `54.0`
- Conversion:
  `-(raw + offset_a - offset_b) * scale_factor + Y_Offset`
- Time minutes: `Time (Seconds) / 60`

### Discontinuity series

- `discontinuity_jumps.csv`: values with a step change; expected jump index
  with `window_size=3`, `threshold=3.0`
- `discontinuity_outliers.csv`: values with a spike; expected outlier index
  with `window_size=5`, `threshold=3.0`
- `discontinuity_gaps.csv`: irregular timestamps; expected gap index with
  `threshold_factor=3.0`

## Versioning

1. Keep `contract_version` identical in `docs/scientific-reference-contract.md`,
   `manifest.json`, and `expected.json`.
2. When changing fixture values, schema rules, or expected outputs, bump the
   version and update all three repositories in coordinated PRs.
3. Do not silently change golden numbers in one repo only.

## Local verification

- `Seatek_Analysis`: R `testthat` suite includes
  `test-scientific-reference.R`
- `Hydrograph_Versus_Seatek_Sensors_Project`:
  `python3 -m pytest tests/test_scientific_reference.py`
- `series_correction_project_updated`:
  `.venv/bin/python -m pytest scripts/tests/test_scientific_reference.py`
