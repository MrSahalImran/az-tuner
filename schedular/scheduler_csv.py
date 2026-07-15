#!/usr/bin/env python3
"""
scheduler_csv.py

CSV companion to scheduler_json.py. Emits the SAME VM power-scheduling
recommendations as a flat CSV instead of the FinOps JSON envelope — so the output
can be diffed directly against a Vega "Scheduling Metrics" export (the leading
columns deliberately mirror Vega's) and dropped into a spreadsheet.

It REUSES the engine (scheduler_json.py) rather than re-deriving anything, and has
two modes:

  1. LIVE  (default): run the full pipeline (discovery -> hourly metrics ->
     classify -> cost) and write the CSV.
        python3 scheduler_csv.py --config-dir ~/.eptura --test
        python3 scheduler_csv.py --config-dir ~/.eptura --output vms.csv

  2. CONVERT (--from-json PATH): flatten an EXISTING scheduler JSON (envelope,
     bare category, or list) to CSV — no Azure calls, instant.
        python3 scheduler_json.py --config-dir ~/.eptura --category-json-output s.json
        python3 scheduler_csv.py --from-json s.json --output vms.csv

NOTE ON SAVINGS RATE vs VEGA
----------------------------
This engine is SCHEDULING-ONLY, so its Savings Rate is the pure parked-hours
fraction (Nights&Weekends 0.61, Weekends 0.29, Evenings 0.33, Deallocate 1.0).
Vega's higher rates (e.g. 0.83) bundle a SEPARATE resize (~0.5x) that this engine
never recommends. The two are directly comparable per-VM only after removing that
resize factor. See scheduler_json.py for the full derivation.
"""

import argparse
import csv
import json
import os
import sys
from datetime import datetime

# Import the engine as a module (its work is behind `if __name__ == "__main__"`).
import importlib.util

_HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("scheduler_json", os.path.join(_HERE, "scheduler_json.py"))
sj = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sj)


# ── Vega-style phrasing per schedule (so the CSV lines up with Vega's export) ──
VEGA_SIZING = {
    # Vega puts a full power-off under "Sizing Recommendation"; schedule-only rows
    # leave it blank. We mirror that exactly.
    "DEALLOCATE_24X7":     "ShutDown Resource - Recommended",
    "NIGHTS_AND_WEEKENDS": "",
    "WEEKENDS":            "",
    "EVENINGS":            "",
}
VEGA_SCHEDULE = {
    "DEALLOCATE_24X7":     "Evening & Weekend CPU <= 5% - Strongly Recommend Enterprise Scheduling on Nights & Weekends",
    "NIGHTS_AND_WEEKENDS": "Evening & Weekend CPU <= 25% - Recommend Enterprise Scheduling on Nights & Weekends",
    "WEEKENDS":            "Weekend CPU Between 6% & 25% - Recommend Enterprise Scheduling on Weekends",
    "EVENINGS":            "Evening CPU Between 6% & 25% - Recommend Enterprise Scheduling 7PM to 6AM",
}

# CSV columns: Vega-comparable block first, then our transparency columns.
COLUMNS = [
    # ── Vega-comparable ──
    "Sizing Recommendation",
    "Recommended Enterprise Scheduling",
    "Cloud Provider",
    "Cloud Provider Identifier",
    "Cloud Region",
    "Resource Kind",
    "Resource Type",
    "Container Type",
    "Resource ID",
    "Resource Name",
    "Product Detail Category",
    "Monthly Net Fiscal",
    "Monthly Savings",
    "Savings Rate",
    "Currency",
    # ── Our signal / transparency ──
    "Action",
    "Confidence",
    "Timezone",
    "Evening Peak CPU %",
    "Evening P95 CPU %",
    "Weekend Peak CPU %",
    "Weekend P95 CPU %",
    "Business Peak CPU %",
    "Evening Activity",
    "Weekend Activity",
    "Activity Guard Blocks",
    "Parked Hrs/Wk",
    "Running Hrs/Wk",
    "History Days",
    "Vetoes",
    "Description",
]


def _num(v):
    return "" if v is None else v


def _win(rec: dict, name: str) -> dict:
    return ((rec.get("currentConfig") or {}).get("windows") or {}).get(name) or {}


def rec_to_row(rec: dict) -> dict:
    """Flatten one recommendation dict (from the JSON shape) into a CSV row dict."""
    meta = rec.get("metadata") or {}
    rc = rec.get("recommendedConfig") or {}
    cc = rec.get("currentConfig") or {}
    sched = meta.get("scheduleType", "")
    ev, wk, bus = _win(rec, "evening"), _win(rec, "weekend"), _win(rec, "business")
    blocks = meta.get("activityGuardBlocks") or {}
    blocks_str = "; ".join(f"{w}:{r}" for w, r in blocks.items())
    sub_id = rec.get("subscriptionId", "")
    sub_name = rec.get("subscriptionName", "")
    identifier = f"{sub_name} ({sub_id})" if sub_name else sub_id

    res_type = cc.get("resourceType") or meta.get("resourceType") or "VirtualMachine"
    size = cc.get("size") or meta.get("size") or cc.get("vmSize") or meta.get("vmSize") or ""
    product = meta.get("productCategory") or (
        "Managed DB Usage" if res_type == "SqlManagedInstance" else "Virtual Machine Usage")

    def _act(w: dict) -> str:
        v = w.get("peakActivity")
        if v is None:
            v = w.get("peakNetMbPerHr")            # backward-compat with older JSON
        if v is None:
            return ""
        unit = w.get("activityUnit") or ("MB/hr" if res_type == "VirtualMachine" else "")
        return f"{v} {unit}".strip()

    return {
        "Sizing Recommendation":             VEGA_SIZING.get(sched, ""),
        "Recommended Enterprise Scheduling": VEGA_SCHEDULE.get(sched, sched),
        "Cloud Provider":                    "Azure",
        "Cloud Provider Identifier":         identifier,
        "Cloud Region":                      rec.get("region", ""),
        "Resource Kind":                     res_type,
        "Resource Type":                     size,
        "Container Type":                    "No Container",
        "Resource ID":                       rec.get("resourceId", ""),
        "Resource Name":                     rec.get("resourceName", ""),
        "Product Detail Category":           product,
        "Monthly Net Fiscal":                _num(meta.get("monthlyComputeCost")),
        "Monthly Savings":                   _num(rec.get("potentialSavings")),
        "Savings Rate":                      _num(meta.get("savingsRate")),
        "Currency":                          rec.get("currency", ""),
        "Action":                            rec.get("action", ""),
        "Confidence":                        meta.get("confidence", ""),
        "Timezone":                          meta.get("timezone", ""),
        "Evening Peak CPU %":                _num(ev.get("peakCpuPct")),
        "Evening P95 CPU %":                 _num(ev.get("p95CpuPct")),
        "Weekend Peak CPU %":                _num(wk.get("peakCpuPct")),
        "Weekend P95 CPU %":                 _num(wk.get("p95CpuPct")),
        "Business Peak CPU %":               _num(bus.get("peakCpuPct")),
        "Evening Activity":                  _act(ev),
        "Weekend Activity":                  _act(wk),
        "Activity Guard Blocks":             blocks_str,
        "Parked Hrs/Wk":                     _num(rc.get("parkedHoursPerWeek")),
        "Running Hrs/Wk":                    _num(rc.get("runningHoursPerWeek")),
        "History Days":                      _num(meta.get("historyDays")),
        "Vetoes":                            "; ".join(meta.get("vetoes") or []),
        "Description":                       rec.get("description", ""),
    }


def _recommendations_from_obj(obj) -> list[dict]:
    """Pull scheduler recommendations from an envelope / category / list."""
    cats: list[dict]
    if isinstance(obj, list):
        cats = obj
    elif isinstance(obj, dict) and isinstance(obj.get("categories"), list):
        cats = obj["categories"]
    elif isinstance(obj, dict) and "factorKey" in obj:
        cats = [obj]
    elif isinstance(obj, dict) and isinstance(obj.get("recommendations"), list):
        cats = [obj]
    else:
        raise RuntimeError("unrecognized JSON shape (no categories / factorKey / recommendations)")

    # Prefer our category; fall back to every category if none match.
    ours = [c for c in cats if isinstance(c, dict) and c.get("factorKey") == sj.FACTOR_KEY]
    use = ours or [c for c in cats if isinstance(c, dict)]
    recs: list[dict] = []
    for c in use:
        recs.extend(c.get("recommendations") or [])
    return recs


def write_csv(recs: list[dict], path: str) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        for rec in recs:
            w.writerow(rec_to_row(rec))
    os.replace(tmp, path)


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Emit Azure VM power-scheduling recommendations as CSV (Vega-comparable columns).")
    p.add_argument("--from-json", default=None, metavar="PATH",
                   help="Convert an existing scheduler JSON (envelope/category/list) to CSV — no Azure calls.")
    p.add_argument("--output", default=None, help="CSV output path (auto-named if omitted).")
    # Live-mode flags (mirror scheduler_json.py; ignored with --from-json).
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--lookback-days", type=int, default=30,
                   help="Hourly CPU/network window in days (default 30; capped at retention 90).")
    p.add_argument("--min-history-days", type=int, default=sj.MIN_HISTORY_DAYS,
                   help=f"Skip VMs with fewer than this many distinct days of history (default {sj.MIN_HISTORY_DAYS}).")
    p.add_argument("--net-guard-mb", type=float, default=sj.DEFAULT_NET_GUARD_MB,
                   help=f"VM: peak hourly (Net In+Out) MB above which a window is 'busy' (default {sj.DEFAULT_NET_GUARD_MB:.0f}).")
    p.add_argument("--kinds", default="vm,mi",
                   help="Comma-separated resource kinds to scan: vm, mi (default: vm,mi).")
    p.add_argument("--mi-io-guard", type=float, default=sj.DEFAULT_MI_IO_GUARD,
                   help=f"SQL MI: peak io_requests/sec above which a window is 'busy' (default {sj.DEFAULT_MI_IO_GUARD:.0f}).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state.")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--strict", action="store_true", help="Abort if any subscription fails.")
    return p.parse_args()


def _default_out_name(args: argparse.Namespace) -> str:
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    if args.from_json:
        stem = os.path.splitext(os.path.basename(args.from_json))[0]
        return f"{stem}.csv"
    client = (os.path.basename(os.path.normpath(os.path.expanduser(args.config_dir))).lstrip(".")
              or "scheduler") if args.config_dir else "scheduler"
    return f"scheduler_{client}_{ts}.csv"


def main() -> int:
    args = parse_args()
    out = args.output or _default_out_name(args)

    # ── Convert mode ──────────────────────────────────────────────────────────
    if args.from_json:
        try:
            with open(args.from_json, "r", encoding="utf-8") as f:
                obj = json.load(f)
        except (OSError, json.JSONDecodeError) as exc:
            sj.LOG.log(f"ERROR reading {args.from_json}: {exc}")
            return 1
        recs = _recommendations_from_obj(obj)
        write_csv(recs, out)
        sj.LOG.log(f"CSV written -> {out}  ({len(recs)} recommendation(s) from {args.from_json})")
        return 0

    # ── Live mode (reuse the engine) ──────────────────────────────────────────
    lookback = max(args.min_history_days, min(args.lookback_days, sj.METRIC_RETENTION_DAYS))
    if lookback != args.lookback_days:
        sj.LOG.log(f"NOTE: lookback clamped to {lookback}d (retention / min history).")
    if sj.ZoneInfo is None:
        sj.LOG.log("WARNING: zoneinfo unavailable (Python < 3.9) — all windows bucketed in UTC.")

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            sj.LOG.log(f"ERROR: --config-dir '{args.config_dir}' does not exist.")
            return 1
        sj._AZURE_CONFIG_DIR = cfg     # engine reads this module global for auth
        sj.LOG.log(f"Using client config dir: {cfg}")
    else:
        sj.LOG.log("Using default Azure CLI session (no --config-dir).")

    kinds = [k.strip() for k in args.kinds.split(",") if k.strip()]
    unknown = [k for k in kinds if k not in sj.KINDS]
    if unknown:
        sj.LOG.log(f"ERROR: unknown --kinds value(s): {', '.join(unknown)}. Available: {', '.join(sj.KIND_ORDER)}.")
        return 2
    kinds = [k for k in sj.KIND_ORDER if k in kinds]        # canonical order
    guards = {"vm": args.net_guard_mb, "mi": args.mi_io_guard}

    account = sj.ensure_logged_in()
    sj.LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")
    sj.ensure_graph_extension()

    recommendations, _meta = sj.analyze(args, lookback, guards, kinds, args.strict)
    write_csv(recommendations, out)
    sj.LOG.log(f"CSV written -> {out}  ({len(recommendations)} recommendation(s))")
    return 0


if __name__ == "__main__":
    sys.exit(main())
