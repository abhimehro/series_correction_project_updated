# AGENTS.md

## Cursor Cloud specific instructions

### Project overview

CLI tool to detect and correct discontinuities (jumps, gaps, outliers) in Seatek
sensor time-series data. Outputs corrected Excel files. No frontend, no
database, no Docker required. See `README.md` for full details.

### Key commands

| Task                 | Command                                                                                                                   |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Install deps         | `python3.12 -m venv --clear .venv && .venv/bin/pip install -r scripts/requirements-dev.txt && .venv/bin/pip install -e .` |
| Packaging gate       | `.venv/bin/python scripts/check_packaging.py` (needs `tomli` on 3.10)                                                     |
| Run tests            | `.venv/bin/python -m pytest scripts/tests/ -v`                                                                            |
| Run tests + coverage | `.venv/bin/python -m pytest --cov=scripts scripts/tests/ -v`                                                              |
| Lint                 | `.venv/bin/python -m flake8 scripts/` (see `setup.cfg`)                                                                   |
| CLI help             | `.venv/bin/seatek-correction --help`                                                                                      |
| CLI dry-run          | `.venv/bin/seatek-correction --series 26 --river-miles 54.0 53.0 --years 1995 1996 --dry-run`                             |
| Batch processing     | `.venv/bin/python scripts/manual_batch_run.py`                                                                            |

### Non-obvious caveats

- **Runtime dependencies are pinned** in `pyproject.toml` `[project].dependencies`
  (`pandas`, `numpy`, `openpyxl` with exact `==`). Root `requirements.txt` and
  `scripts/requirements.txt` mirror those pins; `scripts/requirements-dev.txt`
  mirrors optional `dev` deps. CI fails closed via `scripts/check_packaging.py`
  if metadata is missing or the mirrors drift. Dev tools are not runtime
  dependencies.
- **Mocks**: `scripts/tests/test_batch_correction.py` uses `unittest.mock`
  (stdlib). No third-party `mock` package is required.
- **Test status**: The full suite passes with
  `.venv/bin/python -m pytest scripts/tests/ -v`.
- **Test path**: CI collects `scripts/tests/` only
  (`.github/workflows/python-tests.yml`). Root
  `tests/test_refactoring_agent_workflow.py` imports PyYAML, which
  `scripts/requirements-dev.txt` does not pin, so `pytest tests/` fails after
  the documented dev install.
- **Data files**: `.txt` sensor data files in `data/` are committed for Series
  26 and 27. The CLI writes `Year_*_Data.xlsx` into that same data directory
  (`BatchConfig.output_dir` is unset). `scripts/manual_batch_run.py` is the
  entry that sets `output_dir` to `data/output/`.
- Deps live in the repo-local `.venv` (created by the Install deps row or the
  Devin blueprint's maintenance step). Use `.venv/bin/...` commands — bare
  `python3`/`pip3` fails with `externally-managed-environment` on
  Homebrew-Python machines such as the snapshot build machine. The venv needs
  Python >=3.10 (`requires-python` in `pyproject.toml`); `python3.12` is the
  preferred local interpreter. CI tests 3.10 and 3.11 only
  (`.github/workflows/python-tests.yml`). A bare `python3` may resolve to a
  3.9 stub.

### CodeScene review/salvage trigger

During automated PR review or salvage sessions, if CodeScene is red on a PR,
post:

```bash
/cs-agent skill:fix-code-health-degradations
```

Then wait for that run to complete before final defer/salvage disposition.

## Learned User Preferences

- Do not commit local editable-install build metadata when finishing unrelated
  sessions.

## Learned Workspace Facts

- Prefer not staging `seatek_series_correction.egg-info/` or other
  editable-install metadata; keep `*.egg-info/` gitignored.

<!-- gitnexus:start -->

# GitNexus — Code Intelligence

This project is indexed by GitNexus as **series_correction_project_updated**
(717 symbols, 1471 relationships, 53 execution flows).

> Index stale? Run `node .gitnexus/run.cjs analyze --index-only` from the
> project root — it auto-selects an available runner. No `.gitnexus/run.cjs`
> yet? Bootstrap with `npx`, `bunx`, or `pnpm dlx` — e.g.
> `bunx gitnexus@latest analyze` (npm 11 npx crash; #1939).

## Always Do

- **MUST run impact before editing.** Use
  `impact({target: "symbolName", direction: "upstream"})` or
  `node .gitnexus/run.cjs impact "symbolName" --direction upstream --repo .`;
  report callers, processes, and risk. Never substitute grep for graph analysis.
- **MUST analyze graph changes before committing.** Use
  `detect_changes({scope: "all"})` (MCP) or
  `node .gitnexus/run.cjs detect-changes --scope all --repo .` (CLI fallback).
  `partial: true` or `truncated: true` is not a clean check — a zero means
  unseen, not unaffected; re-run it. For regression review:
  `detect_changes({scope: "compare", base_ref: "main"})` or
  `node .gitnexus/run.cjs detect-changes --scope compare --base-ref "main" --repo .`.
- MUST warn on HIGH/CRITICAL `risk` pre-edit; never use `riskSharedAxes` to
  waive a HIGH/CRITICAL `risk` warning. Compare File/symbol: MCP File omits
  axes; Graph-RAG expands File.
- **MUST treat `risk: UNKNOWN` as unresolved, not as low.** An empty caller set
  is not evidence the symbol is unused — it can also mean the callers are not
  resolvable by the index (plain-object property access, dynamic dispatch,
  cross-language calls). `impact` pairs `UNKNOWN` with a `riskNote` saying so.
  Confirm with a text search before treating the symbol as safe to change or
  delete; do not proceed on the strength of a zero.
- **MUST use `query({search_query: "concept"})` for concepts/flows,
  `context({name: "symbolName"})` for a named symbol, or `impact` for blast
  radius, on read-only callers, dependencies, imports, or execution flow.**
  Graph first; text search only for empty/`UNKNOWN`/literals.
- For security review, `explain({target: "fileOrSymbol"})` lists taint findings
  (source→sink flows; needs `analyze --pdg`).

## Never Do

- NEVER edit a function, class, or method before MCP/CLI impact analysis.
- NEVER ignore HIGH or CRITICAL risk warnings from impact analysis, and never
  read `UNKNOWN` as an all-clear — it means the walk could not answer, which is
  the one verdict that requires confirming by other means.
- NEVER rename symbols with find-and-replace — use `rename` which understands
  the call graph.
- NEVER commit before MCP/CLI graph change analysis.

## Resources

| Resource                                                           | Use for                                  |
| ------------------------------------------------------------------ | ---------------------------------------- |
| `gitnexus://repo/series_correction_project_updated/context`        | Codebase overview, check index freshness |
| `gitnexus://repo/series_correction_project_updated/clusters`       | All functional areas                     |
| `gitnexus://repo/series_correction_project_updated/processes`      | All execution flows                      |
| `gitnexus://repo/series_correction_project_updated/process/{name}` | Step-by-step execution trace             |

## CLI

| Task                                         | Read this skill file                               |
| -------------------------------------------- | -------------------------------------------------- |
| Understand architecture / "How does X work?" | `.claude/skills/gitnexus-exploring/SKILL.md`       |
| Blast radius / "What breaks if I change X?"  | `.claude/skills/gitnexus-impact-analysis/SKILL.md` |
| Trace bugs / "Why is X failing?"             | `.claude/skills/gitnexus-debugging/SKILL.md`       |
| Rename / extract / split / refactor          | `.claude/skills/gitnexus-refactoring/SKILL.md`     |
| Tools, resources, schema reference           | `.claude/skills/gitnexus-guide/SKILL.md`           |
| Index, status, clean, wiki CLI commands      | `.claude/skills/gitnexus-cli/SKILL.md`             |
| Work in the Tests area (170 symbols)         | `.claude/skills/gitnexus-area-tests/SKILL.md`      |
| Work in the Scripts area (101 symbols)       | `.claude/skills/gitnexus-area-scripts/SKILL.md`    |

<!-- gitnexus:end -->
