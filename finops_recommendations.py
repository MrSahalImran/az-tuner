#!/usr/bin/env python3
"""
finops_recommendations.py

TOP-LEVEL master that produces ONE combined FinOps recommendation JSON across
MULTIPLE Azure services by running each service's wrapper and merging their
category outputs into a single envelope.

SERVICES (registry — add a new service by appending to SERVICES)
----------------------------------------------------------------
  appservice    -> appservice/appservice_recommendations.py
                   (cleaner_appservice_compute, overprovisioned_appservice_compute,
                    modernisation_appservice_compute)
  loadbalancer  -> loadbalancer/loadbalancer_recommendations.py
                   (cleaner_lb_specialized, … future LB leaf scripts)
  sqldatabase   -> sqlDatabase/sqldatabase_recommendations.py
                   (cleaner_asd_database, … future SQL leaf scripts)
  redis         -> redis/redis_recommendations.py
                   (cleaner_redis_database, … future Redis leaf scripts)
  snapshots     -> snapshots/snapshots_recommendations.py
                   (cleaner_snapshot_storage, … future Snapshot leaf scripts)
  backup        -> backup/backup_recommendations.py
                   (cleaner_backup_storage, … future Azure Backup leaf scripts)

DESIGN
------
  Two tiers:
    leaf script   -> emits ONE category   (e.g. cleaner_json.py)
    service wrapper-> emits an ENVELOPE of its categories  (e.g. *_recommendations.py)
    master (this) -> runs each service wrapper, harvests its `.categories`, and
                     concatenates them into one envelope.

  1. Create a temporary run directory.
  2. For each selected service, run its wrapper with --output <tempfile> plus the
     common flags and that service's declared service-specific flags.
  3. ALL-OR-NOTHING: if ANY service wrapper exits non-zero (or its output is
     missing/unreadable), stop and exit non-zero WITHOUT writing the combined JSON.
  4. Concatenate every service's categories (in service order) into the final
     envelope (runId / mavName / mavId / generatedAt / categories) and write it
     ATOMICALLY.

Each service wrapper runs independently (its own az session check + discovery).
Per-subscription failures inside a service are tolerated and recorded in that
category's metadata, UNLESS --strict is passed (then a service aborts non-zero on
the first subscription failure, which fails the whole run by all-or-nothing).

COMPLETENESS
------------
The per-leaf rate-limiting/pacing is KEPT deliberately — it is what stops Azure
from 429-dropping records, so it is how we fetch ALL records. But a subscription
that still exhausts its retries under load is dropped by its leaf and only noted
in metadata.failedSubscriptions. After harvesting, the master AUDITS every
category's failedSubscriptions and WARNS about any subscription whose records
could not be fully fetched — so an incomplete run is never silent. Pass
--require-complete to turn any such gap into a hard failure (write nothing,
non-zero exit), guaranteeing the combined JSON is complete.

USAGE
-----
  python3 finops_recommendations.py --config-dir ~/.eptura --output finops.json
  python3 finops_recommendations.py --test
  python3 finops_recommendations.py --services loadbalancer --lookback-days 60
  python3 finops_recommendations.py --services appservice --threshold 25 --target 55
"""

import argparse
import json
import os
import re
import sys
import tempfile
import shutil
import subprocess
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))

# Service registry. Each service is a wrapper that emits an ENVELOPE via --output.
#   cmd   : path (relative to this file) to the service wrapper
#   out   : temp filename for its envelope
#   flags : service-specific argparse dests this service accepts (see SERVICE_FLAG_CLI)
# Add a new service by appending an entry here (and its flags below if any).
SERVICES: dict[str, dict] = {
    "appservice": {
        "cmd":   os.path.join("appservice", "appservice_recommendations.py"),
        "out":   "appservice.json",
        "flags": ["threshold", "target", "ceiling", "empty_only", "include_hardware_refresh"],
    },
    "loadbalancer": {
        "cmd":   os.path.join("loadbalancer", "loadbalancer_recommendations.py"),
        "out":   "loadbalancer.json",
        "flags": ["lb_only", "appgw_only", "lookback_days", "no_lock_check"],
    },
    "sqldatabase": {
        "cmd":   os.path.join("sqlDatabase", "sqldatabase_recommendations.py"),
        "out":   "sqldatabase.json",
        "flags": [],
    },
    "redis": {
        "cmd":   os.path.join("redis", "redis_recommendations.py"),
        "out":   "redis.json",
        "flags": ["lookback_days", "no_lock_check"],
    },
    "snapshots": {
        "cmd":   os.path.join("snapshots", "snapshots_recommendations.py"),
        "out":   "snapshots.json",
        "flags": ["min_age_days", "incremental_only", "full_only", "no_lock_check"],
    },
    "backup": {
        "cmd":   os.path.join("backup", "backup_recommendations.py"),
        "out":   "backup.json",
        "flags": ["min_age_days", "include_empty_vaults", "no_lock_check"],
    },
    # ── Saurabh's tuner-final engines, adapted via saurabh/bridge.py ───────────
    # These are src-layout packages (pydantic/httpx/loguru/azure-identity); run the
    # pipeline under saurabh/requirements.txt deps. No service-specific master flags.
    "disk": {
        "cmd":   os.path.join("saurabh", "disk_recommendations.py"),
        "out":   "disk.json",
        "flags": [],
    },
    "vm": {
        "cmd":   os.path.join("saurabh", "vm_recommendations.py"),
        "out":   "vm.json",
        "flags": [],
    },
    "natgateway": {
        "cmd":   os.path.join("saurabh", "natgateway_recommendations.py"),
        "out":   "natgateway.json",
        "flags": [],
    },
    "ipaddress": {
        "cmd":   os.path.join("saurabh", "ipaddress_recommendations.py"),
        "out":   "ipaddress.json",
        "flags": [],
    },
    "postgresql": {
        "cmd":   os.path.join("saurabh", "postgresql_recommendations.py"),
        "out":   "postgresql.json",
        "flags": [],
    },
    # ── Co-worker 1's azure-tuner engines, adapted via azuretuner/bridge.py ────
    # Flat scripts using the az CLI (openpyxl optional). No service-specific flags.
    "functions": {
        "cmd":   os.path.join("azuretuner", "functions_recommendations.py"),
        "out":   "functions.json",
        "flags": [],
    },
    "blob": {
        "cmd":   os.path.join("azuretuner", "blob_recommendations.py"),
        "out":   "blob.json",
        "flags": [],
    },
    "files": {
        "cmd":   os.path.join("azuretuner", "files_recommendations.py"),
        "out":   "files.json",
        "flags": [],
    },
    "containerregistry": {
        "cmd":   os.path.join("azuretuner", "containerregistry_recommendations.py"),
        "out":   "containerregistry.json",
        "flags": [],
    },
}
# Order categories appear in the final JSON.
SERVICE_ORDER = ["appservice", "loadbalancer", "sqldatabase", "redis", "snapshots", "backup",
                 "disk", "vm", "natgateway", "ipaddress", "postgresql",
                 "functions", "blob", "files", "containerregistry"]

# dest -> (cli flag, kind). kind="store_true" appends the flag when truthy;
# kind="value" appends `flag value` when not None.
SERVICE_FLAG_CLI = {
    # App Service
    "threshold":                ("--threshold", "value"),
    "target":                   ("--target", "value"),
    "ceiling":                  ("--ceiling", "value"),
    "empty_only":               ("--empty-only", "store_true"),
    "include_hardware_refresh": ("--include-hardware-refresh", "store_true"),
    # Load Balancer
    "lb_only":                  ("--lb-only", "store_true"),
    "appgw_only":               ("--appgw-only", "store_true"),
    "lookback_days":            ("--lookback-days", "value"),
    "no_lock_check":            ("--no-lock-check", "store_true"),
    # Snapshots
    "min_age_days":             ("--min-age-days", "value"),
    "incremental_only":         ("--incremental-only", "store_true"),
    "full_only":                ("--full-only", "store_true"),
    # Backup
    "include_empty_vaults":     ("--include-empty-vaults", "store_true"),
}


def _log(msg: str) -> None:
    print(f"[finops] {msg}", flush=True, file=sys.stderr)


def _load_subs_file(path: str) -> list[str]:
    """Parse a --subs-file: one subscription ID per line; blank lines and trailing/
    whole-line #-comments ignored. Returns lowercased IDs (order preserved)."""
    ids: list[str] = []
    with open(os.path.expanduser(path), "r", encoding="utf-8") as f:
        for line in f:
            tok = line.split("#", 1)[0].strip()
            if tok:
                ids.append(tok.lower())
    return ids


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run multiple Azure service wrappers and combine them into one FinOps JSON (all-or-nothing).")
    p.add_argument("--services", default=None,
                   help="Comma-separated services to run (default: all). "
                        f"Available: {', '.join(SERVICE_ORDER)}.")
    # Common pass-through (apply to every service wrapper).
    p.add_argument("--test", action="store_true", help="Run each service on the single richest subscription.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict the run to the subscription IDs listed in PATH (one ID per line; "
                        "blank lines and #-comments ignored). Overrides --sub/--test and scans "
                        "exactly those subscriptions, including disabled ones. Use with --mav-id/"
                        "--mav-name to scope a run to one MAV's subscriptions.")
    p.add_argument("--days", type=int, default=30, help="Rolling window in days (default 30).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--strict", action="store_true",
                   help="Pass --strict to each service: a single subscription failure aborts the run.")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--require-complete", action="store_true",
                   help="Fail the whole run (write nothing) if ANY subscription could not be fully "
                        "fetched (e.g. throttled out after retries). Guarantees a complete combined JSON.")
    # App Service-specific (routed only to the appservice service).
    p.add_argument("--threshold", type=float, default=None, help="App Service rightsizer flag threshold %% (default 30).")
    p.add_argument("--target", type=float, default=None, help="App Service rightsizer downsize target %% (default 60).")
    p.add_argument("--ceiling", type=float, default=None, help="App Service rightsizer hard ceiling %% (default target+5).")
    p.add_argument("--empty-only", action="store_true", help="App Service cleaner: only EMPTY plans.")
    p.add_argument("--include-hardware-refresh", action="store_true",
                   help="App Service modernization: also emit neutral/cost-more/unpriced legacy plans.")
    # Load Balancer / Redis (--lb-only/--appgw-only -> LB only; --lookback-days/--no-lock-check -> LB + Redis).
    p.add_argument("--lb-only", action="store_true", help="Load Balancer: only scan Load Balancers.")
    p.add_argument("--appgw-only", action="store_true", help="Load Balancer: only scan Application Gateways.")
    p.add_argument("--lookback-days", type=int, default=None,
                   help="Idle/traffic lookback window in days for LB + Redis (leaf default 30).")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip per-resource lock lookup (LB + Redis + Snapshots + Backup).")
    # Snapshots + Backup share --min-age-days (staleness threshold, leaf default 30).
    p.add_argument("--min-age-days", type=int, default=None,
                   help="Staleness threshold in days for Snapshots (snapshot age) and Backup "
                        "(last recovery point age); leaf default 30.")
    p.add_argument("--incremental-only", action="store_true",
                   help="Snapshots: only scan incremental snapshots.")
    p.add_argument("--full-only", action="store_true",
                   help="Snapshots: only scan full (non-incremental) snapshots.")
    # Backup-specific (routed only to the backup service).
    p.add_argument("--include-empty-vaults", action="store_true",
                   help="Backup: also flag Recovery Services vaults with no protected items (~0 cost).")
    # Envelope-level (master owns these).
    p.add_argument("--output", default=None, help="Final combined JSON path (auto-named if omitted).")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    p.add_argument("--keep-temp", action="store_true", help="Do not delete the temporary run directory.")
    return p.parse_args()


def _selected_services(args: argparse.Namespace) -> list[str]:
    if not args.services:
        return list(SERVICE_ORDER)
    chosen = [s.strip() for s in args.services.split(",") if s.strip()]
    unknown = [s for s in chosen if s not in SERVICES]
    if unknown:
        _log(f"ERROR: unknown service(s): {', '.join(unknown)}. Available: {', '.join(SERVICE_ORDER)}.")
        sys.exit(2)
    # Preserve canonical order.
    return [s for s in SERVICE_ORDER if s in chosen]


def _service_args(svc: str, args: argparse.Namespace, out_path: str) -> list[str]:
    spec = SERVICES[svc]
    cmd = [sys.executable, os.path.join(HERE, spec["cmd"]), "--output", out_path, "--days", str(args.days)]
    if args.config_dir:
        cmd += ["--config-dir", args.config_dir]
    if args.test:
        cmd += ["--test"]
    if args.sub:
        cmd += ["--sub", args.sub]
    if args.subs_file:
        cmd += ["--subs-file", os.path.abspath(os.path.expanduser(args.subs_file))]
    if args.strict:
        cmd += ["--strict"]
    if args.include_disabled_subs:
        cmd += ["--include-disabled-subs"]
    for dest in spec.get("flags", []):
        cli, kind = SERVICE_FLAG_CLI[dest]
        val = getattr(args, dest, None)
        if kind == "store_true" and val:
            cmd += [cli]
        elif kind == "value" and val is not None:
            cmd += [cli, str(val)]
    return cmd


def _extract_categories(obj) -> list[dict]:
    """Harvest categories from a service output: envelope -> .categories,
    bare list -> as-is, lone category dict -> [it]."""
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict):
        if isinstance(obj.get("categories"), list):
            return obj["categories"]
        if "factorKey" in obj:
            return [obj]
    raise RuntimeError("unrecognized output shape (no categories / factorKey)")


def _collect_incomplete(categories: list[dict]) -> list[dict]:
    """Scan harvested categories for subscriptions a leaf could NOT fully fetch
    (recorded in metadata.failedSubscriptions — e.g. throttled out after retries).
    Records for these subscriptions are missing from the combined JSON. Returns a
    flat list of {factorKey, subscriptionId, subscriptionName, phase, error}."""
    problems: list[dict] = []
    for cat in categories:
        if not isinstance(cat, dict):
            continue
        fk = cat.get("factorKey", "?")
        meta = cat.get("metadata") or {}
        for fs in meta.get("failedSubscriptions") or []:
            fs = fs or {}
            problems.append({
                "factorKey":        fk,
                "subscriptionId":   fs.get("subscriptionId", "?"),
                "subscriptionName": fs.get("subscriptionName", ""),
                "phase":            fs.get("phase", ""),
                "error":            fs.get("error", ""),
            })
    return problems


def _run_service(svc: str, args: argparse.Namespace, out_path: str) -> list[dict]:
    """Run one service wrapper; return its category objects, or raise RuntimeError."""
    cmd = _service_args(svc, args, out_path)
    _log(f"running service '{svc}' …")
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=None, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"service '{svc}' exited with code {proc.returncode}")
    if not os.path.isfile(out_path):
        raise RuntimeError(f"service '{svc}' did not write its output ({out_path})")
    try:
        with open(out_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"service '{svc}' produced unreadable JSON: {exc}") from exc
    cats = _extract_categories(data)
    n = sum(len(c.get("recommendations") or []) for c in cats)
    _log(f"service '{svc}' OK — {len(cats)} category(ies), {n} recommendation(s)")
    return cats


def _write_atomic(obj: dict, path: str) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def main() -> int:
    args = parse_args()

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            _log(f"ERROR: --config-dir '{args.config_dir}' does not exist.")
            return 1

    if args.subs_file:
        sf = os.path.abspath(os.path.expanduser(args.subs_file))
        if not os.path.isfile(sf):
            _log(f"ERROR: --subs-file '{args.subs_file}' does not exist.")
            return 1
        n_subs = len(_load_subs_file(sf))
        if not n_subs:
            _log(f"ERROR: --subs-file '{args.subs_file}' contains no subscription IDs.")
            return 1
        _log(f"Restricting run to {n_subs} subscription(s) from {args.subs_file} "
             f"(MAV {args.mav_id or '?'} / {args.mav_name or '?'}).")

    services = _selected_services(args)
    _log(f"services: {', '.join(services)}")

    tmpdir = tempfile.mkdtemp(prefix="finops_reco_")
    _log(f"temp run dir: {tmpdir}")
    categories: list[dict] = []
    try:
        for svc in services:
            out_path = os.path.join(tmpdir, SERVICES[svc]["out"])
            try:
                categories.extend(_run_service(svc, args, out_path))
            except RuntimeError as exc:
                # ALL-OR-NOTHING: abort, write nothing.
                _log(f"FAILED: {exc}")
                _log("Aborting — no combined JSON written (all-or-nothing).")
                return 1

        # COMPLETENESS AUDIT: pacing is kept, so throttling is rare — but a
        # subscription that still exhausts its retries is dropped by its leaf and
        # only noted in metadata.failedSubscriptions. Surface it so an incomplete
        # run is never silent; hard-fail on --require-complete.
        incomplete = _collect_incomplete(categories)
        if incomplete:
            _log(f"WARNING: {len(incomplete)} subscription-level fetch failure(s) — "
                 f"their records are MISSING from the combined JSON:")
            for p in incomplete:
                who = p["subscriptionName"] or p["subscriptionId"]
                _log(f"  - [{p['factorKey']}] {who} "
                     f"({p['phase'] or 'unknown phase'}): {(p['error'] or '')[:160]}")
            if args.require_complete:
                _log("Aborting — --require-complete set and the fetch was incomplete "
                     "(no combined JSON written).")
                return 1
            _log("Proceeding with a PARTIAL result. Re-run, or pass --require-complete "
                 "to enforce completeness.")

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
                      or "finops") if args.config_dir else "finops"
            mav = ""
            if args.mav_name or args.mav_id:
                slug = re.sub(r"[^A-Za-z0-9]+", "", args.mav_name or "")
                parts = [p for p in (slug, str(args.mav_id).strip()) if p]
                mav = ("_" + "_".join(parts)) if parts else ""
            out = f"finops_recommendations_{client}{mav}_{ts}.json"
        _write_atomic(envelope, out)

        total = sum(len(c.get("recommendations") or []) for c in categories)
        _log(f"Combined JSON written -> {out}  ({total} recommendation(s) across "
             f"{len(categories)} categories, {len(services)} service(s))")
        return 0
    finally:
        if args.keep_temp:
            _log(f"keeping temp dir: {tmpdir}")
        else:
            shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
