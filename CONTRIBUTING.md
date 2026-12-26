# Contributing

Thanks for helping keep this Seatek series-correction CLI maintainable.

## Setup

Use `python3` (not `python`). From the repo root:

```bash
pip3 install -r scripts/requirements-dev.txt && pip3 install -e .
python3 -m pytest scripts/tests/ -v
flake8 scripts/
```

See `AGENTS.md` for the full command table and caveats.

## Pull requests

- Prefer small, focused changes. Do not commit `.env`, credentials, or
  `*.egg-info/` from editable installs.
- Follow `.github/PULL_REQUEST_TEMPLATE.md`.
- Runtime pins are authoritative in `pyproject.toml` and mirrored in
  `scripts/requirements.txt`. Keep both in lockstep (CI runs
  `scripts/check_packaging.py`). Do not bump `pandas` to 3.x without a new
  explicit decision. Issue #430, which tracked the spike, was closed as not
  planned.

## Code of Conduct

This project follows [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md).
