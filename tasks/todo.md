# GPA-9 · Fail-closed dependency packaging

## Approach

Make packaging fail closed and migrate the authoritative definition to
`pyproject.toml` (PEP 621 + setuptools). Keep `scripts/requirements*.txt` as
pip-install mirrors with a CI parity gate so Dependabot `/scripts` bumps cannot
drift silently. Do not introduce Poetry (Hydrograph already uses Poetry; this
repo stays on setuptools).

Security: empty/`warn`-only `install_requires` let a package install without its
pinned runtime deps. Missing or drifted pins must fail the build.

## Checklist

- [x] Create `pyproject.toml` (project metadata, exact runtime pins, optional
      `dev` deps, console script, build-system)
- [x] Slim `setup.py` to setuptools stub (no warn-and-continue requirement
      parsing); fail closed via pyproject + CI check
- [x] Add `scripts/check_packaging.py` (stdlib/`tomllib`+`tomli`): require
      pyproject, core deps (`pandas`/`numpy`/`openpyxl`) with `==` pins, and
      parity with `scripts/requirements.txt` + `scripts/requirements-dev.txt`
- [x] Wire check into `.github/workflows/python-tests.yml` before install
- [x] Add focused tests for the packaging check
- [x] Update README / CONTRIBUTING / AGENTS / seatek-testing skill / docs /
      blueprint knowledge for the new authority
- [x] GitNexus detect-changes before commit; run pytest + flake8 (287 passed)
- [x] Open PR (do not merge) — #698
