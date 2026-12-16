# Security model

## Scope

The correction CLI reads local sensor data, identifies discontinuities, and
writes corrected spreadsheets.

## Assets and trust boundaries

The local filesystem holds source readings and corrected workbooks. Upstream
packages run in the CLI's environment. GitHub Actions handles contributor
content and can hold credentials that grant repository access.

## Security invariants

Use these requirements when reviewing changes.

- Validate the series, file paths, and data schemas before processing.
- Keep input files intact and constrain writes to the intended output
  location.
- Use `write_excel_safely` for Excel exports and `write_csv_safely` for CSV
  exports. Both writers in `scripts/spreadsheet_safety.py` sanitize data before
  writing it.
- Review changes to the pinned runtime dependencies in `scripts/requirements.txt`.

## GitHub Actions

GitHub Actions is a separate trust boundary. Assume contributors can control
pull request content and any comments or issue text they can submit. Authorize
the actor and verify the source revision before a job can access secrets,
write to a repository, or publish a release. Use scoped, step-local
credentials and reviewed action versions pinned to commit SHAs. Treat PR and
issue content as data when passing it to shells or AI tools.

## Assumptions

The maintainer supplies the local Seatek data. Findings that require a
malicious Seatek input file may be assigned lower priority. This assumption
applies to local data ingestion. Forks, comments, CI inputs, and dependencies
are independently evaluated.

## Security reporting

Sign in to GitHub to [report a vulnerability privately][report] to the
maintainer.

[report]: https://github.com/abhimehro/series_correction_project_updated/security/advisories/new
