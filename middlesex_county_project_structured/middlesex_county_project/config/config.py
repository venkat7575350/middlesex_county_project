"""
=============================================================================
Shared project configuration  (Middlesex County Lakehouse)
=============================================================================
Every team member has a different Oracle login, so NOTHING personal is hard-coded in the pipelines.

How to use (once per person):
  1. copy  .env.example  ->  .env          (the .env file is private: it is in .gitignore, never share / commit it)
  2. put YOUR own username + password in .env
  3. run the pipelines as usual:  python load_silver_l1.py   /   python load_silver_l2.py

Settings are read in this order (first one found wins):
  1. real environment variables (e.g. set ORACLE_USER=... in PowerShell)
  2. the .env file next to this config.py, then a .env in the current folder
  3. the defaults below (host / port / service / schema are the same for the whole team; user + password are NOT)
=============================================================================
"""
import os
from pathlib import Path

# ---------------------------------------------------------------- team-wide defaults (same for everybody)
DEFAULTS = {
    "ORACLE_HOST": "ec2-3-111-0-185.ap-south-1.compute.amazonaws.com",
    "ORACLE_PORT": "1521",
    "ORACLE_SERVICE": "orcl",
    "ORACLE_SCHEMA": "DEAUG26_RAMANA",      # schema that OWNS the BRZ_ / SILVER_ tables (not necessarily your login)
}
REQUIRED = ("ORACLE_USER", "ORACLE_PASSWORD")


def _load_env_file(path):
    """Tiny .env reader (KEY=VALUE, # comments, optional quotes). Does not override real environment variables."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


_load_env_file(Path(__file__).resolve().parent / ".env")
_load_env_file(Path.cwd() / ".env")


def _get(key):
    return os.environ.get(key) or DEFAULTS.get(key)


def get_oracle_config():
    """Connection settings as a dict (keys: host, port, service_name, user, password, schema)."""
    missing = [k for k in REQUIRED if not _get(k)]
    if missing:
        raise SystemExit(
            "\n[CONFIG] Missing " + ", ".join(missing) + ".\n"
            "  -> copy .env.example to .env and fill in YOUR Oracle username and password\n"
            f"     (looked in: {Path(__file__).resolve().parent / '.env'})\n")
    return {
        "host": _get("ORACLE_HOST"),
        "port": int(_get("ORACLE_PORT")),
        "service_name": _get("ORACLE_SERVICE"),
        "user": _get("ORACLE_USER"),
        "password": _get("ORACLE_PASSWORD"),
        "schema": _get("ORACLE_SCHEMA").upper(),
    }


ORACLE = get_oracle_config()
