import json
import os


def load_config(config_path="scripts/config.json"):
    # SECURITY: reject paths that escape the working directory (CWE-22).
    # Check directory containment BEFORE checking file existence to prevent
    # creating a file enumeration oracle (information exposure).
    base_dir = os.path.realpath(os.getcwd())
    resolved = os.path.realpath(config_path)

    try:
        if os.path.commonpath([base_dir, resolved]) != base_dir:
            raise ValueError("Path traversal detected")
    except ValueError:
        raise ValueError("Path traversal detected") from None

    # SECURITY: translate missing-file errors to a generic message so the
    # absolute path from open() is not leaked to callers (CWE-209). Do not
    # use os.path.exists first — that can mask permission errors as missing.
    try:
        with open(resolved, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError("Config file not found") from None
