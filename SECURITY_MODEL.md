# Security model

## Scope

The correction CLI reads local sensor data, identifies discontinuities, and
writes corrected spreadsheets. Its filesystem, dependencies, and GitHub
Actions are separate trust boundaries.

## Assets and trust boundaries

Protect source readings, corrected workbook integrity, local output paths, and
repository and CI access. Consider upstream dependencies and contributor-
controlled GitHub events.

## Security invariants

Use these requirements when reviewing changes.

- Validate the series, file paths, and data schemas before processing.
- Keep input files intact and constrain writes to the intended output
  location.
- Route spreadsheet export through the sanitizing writers in
  `scripts/spreadsheet_safety.py`.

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

Use [GitHub private vulnerability reporting][report] to send suspected
vulnerabilities to the maintainer.

[report]: https://github.com/abhimehro/series_correction_project_updated/security/advisories/new
