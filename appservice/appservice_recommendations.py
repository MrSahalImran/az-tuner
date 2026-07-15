#!/usr/bin/env python3
"""
appservice_recommendations.py

Wrapper that produces ONE combined App Service FinOps recommendation JSON by running
the three JSON copy scripts and merging their category outputs:

  cleaner_json.py        -> factorKey "cleaner_appservice_compute"
  rightsizer_json.py     -> factorKey "overprovisioned_appservice_compute"
  modernization_json.py  -> factorKey "modernisation_appservice_compute"

DESIGN (per APPSERVICE_JSON_WRAPPER_REQUIREMENTS.md)
----------------------------------------------------
  1. Create a temporary run directory.
  2. Run each copy script with --category-json-output <tempfile> (each writes a
     single category object) plus the relevant pass-through flags.
  3. ALL-OR-NOTHING: if ANY script exits non-zero (or fails to write its category
     file), stop, print the failing script + reason, and exit non-zero WITHOUT
     writing the final combined JSON.
  4. If all three succeed, assemble the final envelope (runId / generatedAt /
     mavName / mavId / categories) and write it ATOMICALLY (temp file then rename).

Each child runs independently (its own az session check, discovery, 30-day window).
Per-subscription failures inside a child are tolerated and recorded in that
category's metadata, UNLESS --strict is passed (then a child aborts non-zero on the
first subscription failure, which fails the whole run by the all-or-nothing rule).

USAGE
-----
  python3 appservice_recommendations.py --config-dir ~/.eptura \
      --output appservice_recommendations.json
  python3 appservice_recommendations.py --test
  python3 appservice_recommendations.py --sub "Prod" --threshold 25 --target 55
  python3 appservice_recommendations.py --strict --include-hardware-refresh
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

# Ordered: (script filename, factorKey, output filename in temp dir).
# Order defines the order of categories in the final JSON.
PIPELINE = [
    ("cleaner_json.py",       "cleaner_appservice_compute",       "cleaner.json"),
    ("rightsizer_json.py",    "overprovisioned_appservice_compute", "rightsizer.json"),
    ("modernization_json.py", "modernisation_appservice_compute", "modernization.json"),
]


def _log(msg: str) -> None:
    print(f"[wrapper] {msg}", flush=True, file=sys.stderr)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run the three App Service JSON scripts and combine them into one JSON (all-or-nothing)."
    )
    # Common pass-through (apply to all three children).
    p.add_argument("--test", action="store_true", help="Run each script on the single richest subscription.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line).")
    p.add_argument("--days", type=int, default=30, help="Rolling window in days (default 30).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--strict", action="store_true",
                   help="Pass --strict to each child: a single subscription failure aborts the run.")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    # Rightsizer-specific.
    p.add_argument("--threshold", type=float, default=None, help="Rightsizer flag threshold %% (default 30).")
    p.add_argument("--target", type=float, default=None, help="Rightsizer downsize target %% (default 60).")
    p.add_argument("--ceiling", type=float, default=None, help="Rightsizer hard ceiling %% (default target+5).")
    # Cleaner-specific.
    p.add_argument("--empty-only", action="store_true", help="Cleaner: only EMPTY plans (skip FULLY_IDLE).")
    # Modernization-specific.
    p.add_argument("--include-hardware-refresh", action="store_true",
                   help="Modernization: also emit neutral/cost-more/unpriced legacy plans.")
    # Envelope-level (wrapper owns these).
    p.add_argument("--output", default=None, help="Final combined JSON path (auto-named if omitted).")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    # Diagnostics.
    p.add_argument("--keep-temp", action="store_true", help="Do not delete the temporary run directory.")
    return p.parse_args()


def _child_args(script: str, args: argparse.Namespace, out_path: str) -> list[str]:
    """Build the argv for a child script with the flags it understands."""
    cmd = [sys.executable, os.path.join(HERE, script), "--category-json-output", out_path,
           "--days", str(args.days)]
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

    if script == "rightsizer_json.py":
        if args.threshold is not None:
            cmd += ["--threshold", str(args.threshold)]
        if args.target is not None:
            cmd += ["--target", str(args.target)]
        if args.ceiling is not None:
            cmd += ["--ceiling", str(args.ceiling)]
    elif script == "cleaner_json.py":
        if args.empty_only:
            cmd += ["--empty-only"]
    elif script == "modernization_json.py":
        if args.include_hardware_refresh:
            cmd += ["--include-hardware-refresh"]
    return cmd


def _run_child(script: str, factor_key: str, out_path: str, args: argparse.Namespace) -> dict:
    """Run one child script; return its validated category object, or raise RuntimeError."""
    cmd = _child_args(script, args, out_path)
    _log(f"running {script} …")
    # stderr inherits (live progress); stdout captured (should be empty).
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
    # Normalise/assert the factorKey so the combined order is authoritative.
    if category.get("factorKey") != factor_key:
        _log(f"WARN: {script} factorKey={category.get('factorKey')!r}; forcing {factor_key!r}")
        category["factorKey"] = factor_key
    n = len(category.get("recommendations") or [])
    _log(f"{script} OK — {n} recommendation(s)")
    return category


def _write_atomic(obj: dict, path: str) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def main() -> int:
    args = parse_args()

    # Validate config-dir early (each child re-validates, but fail fast here).
    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            _log(f"ERROR: --config-dir '{args.config_dir}' does not exist.")
            return 1

    tmpdir = tempfile.mkdtemp(prefix="appservice_reco_")
    _log(f"temp run dir: {tmpdir}")
    categories: list[dict] = []
    try:
        for script, factor_key, fname in PIPELINE:
            out_path = os.path.join(tmpdir, fname)
            try:
                categories.append(_run_child(script, factor_key, out_path, args))
            except RuntimeError as exc:
                # ALL-OR-NOTHING: abort, write nothing.
                _log(f"FAILED: {exc}")
                _log("Aborting — no combined JSON written (all-or-nothing).")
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
                      or "appservice") if args.config_dir else "appservice"
            out = f"appservice_recommendations_{client}_{ts}.json"
        _write_atomic(envelope, out)

        total = sum(len(c.get("recommendations") or []) for c in categories)
        _log(f"Combined JSON written -> {out}  ({total} recommendation(s) across "
             f"{len(categories)} categories)")
        return 0
    finally:
        if args.keep_temp:
            _log(f"keeping temp dir: {tmpdir}")
        else:
            shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
