#!/usr/bin/env python3
"""
snapshots_recommendations.py

Service wrapper that produces ONE combined managed-disk Snapshot FinOps
recommendation JSON by running the Snapshot JSON leaf scripts and merging their
category outputs. Mirrors redis/redis_recommendations.py,
loadbalancer/loadbalancer_recommendations.py and
sqlDatabase/sqldatabase_recommendations.py.

LEAF SCRIPTS (registry — add a new one by appending to PIPELINE)
---------------------------------------------------------------
  snapshot_cleaner_json.py  -> factorKey "cleaner_snapshot_storage"
  (future: snapshot_rightsizer_json.py, … — just add a PIPELINE entry)

DESIGN
------
  1. Create a temporary run directory.
  2. Run each leaf script with --category-json-output <tempfile> (each writes a
     single category object) plus the relevant pass-through flags.
  3. ALL-OR-NOTHING: if ANY leaf exits non-zero (or fails to write its category
     file), stop and exit non-zero WITHOUT writing the combined JSON.
  4. If all succeed, assemble the envelope (runId / mavName / mavId / generatedAt /
     categories) and write it ATOMICALLY.

This wrapper emits a full envelope via --output (default), so the top-level master
(finops_recommendations.py) can run it and harvest its `.categories`.

USAGE
-----
  python3 snapshots_recommendations.py --config-dir ~/.eptura --output snapshots.json
  python3 snapshots_recommendations.py --test
  python3 snapshots_recommendations.py --min-age-days 60 --full-only
"""

import argparse
import json
import os
import sys
import tempfile
import shutil
import subprocess
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))

# Leaf scripts. Each emits ONE category via --category-json-output.
#   file      : script filename (in this directory)
#   factorKey : authoritative category key (forced if the leaf disagrees)
#   out       : temp filename for its category JSON
#   flags     : Snapshot-specific argparse dests this leaf accepts (see SERVICE_FLAG_CLI)
# Add a new Snapshot leaf script by appending an entry here.
PIPELINE = [
    {
        "file":      "snapshot_cleaner_json.py",
        "factorKey": "cleaner_snapshot_storage",
        "out":       "snapshot_cleaner.json",
        "flags":     ["min_age_days", "incremental_only", "full_only", "no_lock_check"],
    },
]

# dest -> (cli flag, kind). kind="store_true" appends the flag when truthy;
# kind="value" appends `flag value` when not None.
SERVICE_FLAG_CLI = {
    "min_age_days":     ("--min-age-days", "value"),
    "incremental_only": ("--incremental-only", "store_true"),
    "full_only":        ("--full-only", "store_true"),
    "no_lock_check":    ("--no-lock-check", "store_true"),
}


def _log(msg: str) -> None:
    print(f"[snapshots-wrapper] {msg}", flush=True, file=sys.stderr)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run the Snapshot JSON leaf scripts and combine them into one JSON (all-or-nothing).")
    # Common pass-through (apply to every leaf).
    p.add_argument("--test", action="store_true", help="Run each leaf on the single richest subscription.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line).")
    p.add_argument("--days", type=int, default=30, help="Cost window in days (default 30).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--strict", action="store_true",
                   help="Pass --strict to each leaf: a single subscription failure aborts the run.")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    # Snapshot-specific (routed only to leaves that declare them in PIPELINE 'flags').
    p.add_argument("--min-age-days", type=int, default=None,
                   help="Only flag snapshots at least this many days old (leaf default 30).")
    p.add_argument("--incremental-only", action="store_true", help="Only scan incremental snapshots.")
    p.add_argument("--full-only", action="store_true", help="Only scan full (non-incremental) snapshots.")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-resource lock lookup.")
    # Envelope-level (wrapper owns these).
    p.add_argument("--output", default=None, help="Combined JSON path (auto-named if omitted).")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    p.add_argument("--keep-temp", action="store_true", help="Do not delete the temporary run directory.")
    return p.parse_args()


def _common_child_args(args: argparse.Namespace, out_path: str) -> list[str]:
    cmd = ["--category-json-output", out_path, "--days", str(args.days)]
    if args.config_dir:
        cmd += ["--config-dir", args.config_dir]
    if args.test:
        cmd += ["--test"]
    if args.sub:
        cmd += ["--sub", args.sub]
    if args.subs_file:
        cmd += ["--subs-file", args.subs_file]
    if args.strict:
        cmd += ["--strict"]
    if args.include_disabled_subs:
        cmd += ["--include-disabled-subs"]
    return cmd


def _child_args(entry: dict, args: argparse.Namespace, out_path: str) -> list[str]:
    cmd = [sys.executable, os.path.join(HERE, entry["file"])] + _common_child_args(args, out_path)
    for dest in entry.get("flags", []):
        cli, kind = SERVICE_FLAG_CLI[dest]
        val = getattr(args, dest, None)
        if kind == "store_true" and val:
            cmd += [cli]
        elif kind == "value" and val is not None:
            cmd += [cli, str(val)]
    return cmd


def _run_child(entry: dict, args: argparse.Namespace, out_path: str) -> dict:
    """Run one leaf script; return its validated category object, or raise RuntimeError."""
    script, factor_key = entry["file"], entry["factorKey"]
    cmd = _child_args(entry, args, out_path)
    _log(f"running {script} …")
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=None, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"{script} exited with code {proc.returncode}")
    if not os.path.isfile(out_path):
        raise RuntimeError(f"{script} did not write its category file ({out_path})")
    try:
        with open(out_path, "r", encoding="utf-8") as f:
            category = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"{script} produced unreadable JSON: {exc}") from exc
    if not isinstance(category, dict) or "recommendations" not in category:
        raise RuntimeError(f"{script} produced a malformed category object")
    if category.get("factorKey") != factor_key:
        _log(f"WARN: {script} factorKey={category.get('factorKey')!r}; forcing {factor_key!r}")
        category["factorKey"] = factor_key
    _log(f"{script} OK — {len(category.get('recommendations') or [])} recommendation(s)")
    return category


def _write_atomic(obj, path: str) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def run_pipeline(args: argparse.Namespace) -> list[dict] | None:
    """Run all leaf scripts. Return the list of category objects, or None on failure."""
    tmpdir = tempfile.mkdtemp(prefix="snapshots_reco_")
    _log(f"temp run dir: {tmpdir}")
    categories: list[dict] = []
    try:
        for entry in PIPELINE:
            out_path = os.path.join(tmpdir, entry["out"])
            try:
                categories.append(_run_child(entry, args, out_path))
            except RuntimeError as exc:
                _log(f"FAILED: {exc}")
                _log("Aborting — no combined JSON written (all-or-nothing).")
                return None
        return categories
    finally:
        if args.keep_temp:
            _log(f"keeping temp dir: {tmpdir}")
        else:
            shutil.rmtree(tmpdir, ignore_errors=True)


def main() -> int:
    args = parse_args()

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            _log(f"ERROR: --config-dir '{args.config_dir}' does not exist.")
            return 1

    categories = run_pipeline(args)
    if categories is None:
        return 1

    now = datetime.now(timezone.utc)
    envelope = {
        "runId":       args.run_id or now.strftime("%Y-%m-%d"),
        "mavName":     args.mav_name,
        "mavId":       args.mav_id,
        "generatedAt": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "categories":  categories,
    }
    out = args.output
    if not out:
        ts = now.strftime("%Y%m%d_%H%M%S")
        client = (os.path.basename(os.path.normpath(os.path.expanduser(args.config_dir))).lstrip(".")
                  or "snapshots") if args.config_dir else "snapshots"
        out = f"snapshots_recommendations_{client}_{ts}.json"
    _write_atomic(envelope, out)
    total = sum(len(c.get("recommendations") or []) for c in categories)
    _log(f"Combined JSON written -> {out}  ({total} recommendation(s) across {len(categories)} categories)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
