"""
Thin setuptools entry for the Seatek Series Correction Project.

Project metadata and dependency pins live in ``pyproject.toml`` (authoritative).
This file only provides a friendly no-args hint and defers to setuptools'
pyproject reader. Do not reintroduce warn-and-continue requirement parsing.
"""

from __future__ import annotations

import sys

from setuptools import setup


def main() -> None:
    """Show install guidance when invoked with no setuptools command."""
    if len(sys.argv) == 1:
        print(
            "setup.py is a build stub. Metadata lives in pyproject.toml.\n"
            "Use pip or a setuptools command, e.g.:\n"
            "  python3 -m pip install -e .           # editable install\n"
            "  python3 -m pip install .[dev]         # runtime + optional dev\n"
            "  python3 -m pip install -r scripts/requirements-dev.txt -e .\n"
            "  python3 -m build                      # wheel/sdist (needs 'build')\n"
            "  python3 setup.py --help               # show setuptools commands"
        )
        raise SystemExit(0)
    # Empty setup() reads [project] / [tool.setuptools] from pyproject.toml.
    setup()


if __name__ == "__main__":
    main()
