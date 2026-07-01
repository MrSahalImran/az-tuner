#!/usr/bin/env python3
"""
overprovisioned.py

Finds OVER-PROVISIONED App Service Plans across an Azure tenant by reading their
ACTUAL peak CPU and memory utilisation for the LAST FULL CALENDAR MONTH, and flags
plans that look right-sizeable.

WHY PEAK, NOT AVERAGE
---------------------
A plan must survive its worst hour, not its average one. If the busiest instance's
busiest hour all month never crossed the threshold, the plan has headroom to spare
and is a downsize candidate. Peak is the conservative, defensible signal — it can't
be fooled by a batch job that an average would smooth away.

FLAG RULE (default threshold 30%)
---------------------------------
  BOTH_LOW  – CPU peak < 30%  AND memory peak < 30%   (strongest downsize candidate)
  CPU_LOW   – only CPU peak < 30%
  MEM_LOW   – only memory peak < 30%
A plan is flagged if EITHER metric's monthly peak is below the threshold.

NOTE ON MEMORY (read this before trusting MEM_LOW)
--------------------------------------------------
Managed runtimes (.NET, JVM, Node) hoard RAM and release it lazily, so a LOW memory
peak is weak evidence and a HIGH memory peak is a strong veto. CPU is the reliable
downsize signal; treat MEM_LOW as advisory and BOTH_LOW as the safe recommendation.

WHAT IS SCANNED
---------------
Only DEDICATED plans (Basic/Standard/Premium/Isolated) with >= 1 app. Free/Shared and
Functions Consumption/Elastic plans either carry no fixed charge or do not emit
CpuPercentage/MemoryPercentage, so they are skipped. Empty plans (0 apps) are the job
of the empty-plan finder — delete them, don't resize them.

METRICS ARE PLAN-LEVEL
----------------------
We query the metric with `--aggregation Maximum` and NO instance split, so each bucket
is the busiest instance's peak that hour, rolled up across the plan. Max-of-roll-up and
max-of-per-instance are identical, so this is the true worst-case peak for the plan.

USAGE
-----
  az login                                  # or isolated: AZURE_CONFIG_DIR=~/.eptura az login
  python3 overprovisioned.py                # full tenant, last calendar month
  python3 overprovisioned.py --test         # single (richest) subscription
  python3 overprovisioned.py --sub "Prod"   # one named subscription
  python3 overprovisioned.py --threshold 25 # custom flag threshold (%)
  python3 overprovisioned.py --config-dir ~/.eptura   # isolated client session

RATE LIMITS HONOURED
--------------------
  Azure Monitor metrics : ~12 000 reads/hr/subscription (≈200/min) — limited per sub.
  ARM reads             : 15 000/hr/subscription
"""

import argparse
import json
import random
import subprocess
import os
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

try:
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "openpyxl", "-q"], check=True)
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

# ── Concurrency / rate knobs ──────────────────────────────────────────────────
MAX_SUB_WORKERS    = 8     # parallel subscription discovery (ARM reads)
MAX_METRIC_WORKERS = 8     # parallel metric fetches
METRIC_SUB_RPM     = 180   # Azure Monitor: stay under ~200 reads/min/subscription
MAX_RETRIES        = 6
RETRY_BASE_SEC     = 15.0

# Tiers/kinds that don't emit plan CPU/Memory % or carry no fixed charge — skip.
FREE_TIER_TOKENS = {"free", "shared", "dynamic"}
FREE_SKU_NAMES   = {"f1", "d1", "y1"}

DEFAULT_THRESHOLD = 30.0
INTERVAL          = "PT1H"
# ──────────────────────────────────────────────────────────────────────────────

_AZURE_CONFIG_DIR: str | None = None


def _az_env() -> dict[str, str] | None:
    if not _AZURE_CONFIG_DIR:
        return None
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = _AZURE_CONFIG_DIR
    return env


class ProgressLogger:
    def __init__(self) -> None:
        self._lock  = threading.Lock()
        self._start = time.monotonic()

    def log(self, msg: str) -> None:
        elapsed = time.monotonic() - self._start
        with self._lock:
            print(f"[{elapsed:7.1f}s] {msg}", flush=True)


LOG = ProgressLogger()


class TokenBucket:
    """Thread-safe token-bucket rate limiter."""

    def __init__(self, rate_per_sec: float, burst: float | None = None) -> None:
        self._rate     = rate_per_sec
        self._capacity = burst if burst is not None else rate_per_sec
        self._tokens   = self._capacity
        self._last     = time.monotonic()
        self._lock     = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait = (1.0 - self._tokens) / self._rate
            time.sleep(wait + random.uniform(0.0, 0.5))


_metric_sub_limiters: dict[str, TokenBucket] = {}
_metric_sub_lock      = threading.Lock()


def _sub_metric_limiter(sub_id: str) -> TokenBucket:
    with _metric_sub_lock:
        if sub_id not in _metric_sub_limiters:
            _metric_sub_limiters[sub_id] = TokenBucket(rate_per_sec=METRIC_SUB_RPM / 60, burst=5)
        return _metric_sub_limiters[sub_id]


# ── Core az wrapper ───────────────────────────────────────────────────────────

def _run_az(args: list[str], subscription_id: str | None = None) -> tuple[Any, str]:
    cmd = ["az"] + args + ["--output", "json"]
    if subscription_id:
        cmd += ["--subscription", subscription_id]
    r = subprocess.run(cmd, capture_output=True, text=True, env=_az_env())
    if r.returncode != 0 or not r.stdout.strip():
        return None, r.stderr.strip()
    try:
        return json.loads(r.stdout), ""
    except json.JSONDecodeError:
        return None, f"JSON parse error: {r.stdout[:200]}"


def _is_throttled(stderr: str, result: Any) -> tuple[bool, float]:
    combined = (stderr or "").lower()
    if result and isinstance(result, dict):
        combined += json.dumps(result.get("error", {})).lower()
    if "429" in combined or "too many requests" in combined or "retryableexception" in combined:
        for token in combined.split():
            try:
                val = float(token.rstrip(".,;"))
                if 1 <= val <= 600:
                    return True, val
            except ValueError:
                pass
        return True, RETRY_BASE_SEC
    return False, 0.0


def az(args: list[str], subscription_id: str | None = None, is_metric: bool = False) -> Any:
    """Run az with backoff retry on throttling. is_metric honours the monitor limiter."""
    if is_metric and subscription_id:
        _sub_metric_limiter(subscription_id).acquire()

    for attempt in range(MAX_RETRIES):
        result, stderr = _run_az(args, subscription_id)
        throttled, retry_after = _is_throttled(stderr, result)
        if not throttled:
            if result is None and stderr:
                LOG.log(f"  WARN: {stderr[:140]}")
            return result

        wait = retry_after * (2 ** attempt) + random.uniform(0, 2)
        LOG.log(f"  RATE-LIMITED (attempt {attempt+1}/{MAX_RETRIES}), retry in {wait:.1f}s …")
        time.sleep(wait)
        if is_metric and subscription_id:
            _sub_metric_limiter(subscription_id).acquire()

    LOG.log(f"  ERROR: gave up after {MAX_RETRIES} retries — {args[:3]}")
    return None


# ── Auth / session ────────────────────────────────────────────────────────────

def ensure_logged_in() -> dict:
    account, stderr = _run_az(["account", "show"])
    if not account:
        where = f"in config dir '{_AZURE_CONFIG_DIR}'" if _AZURE_CONFIG_DIR else "in the default session"
        print(f"ERROR: no active Azure session {where}.")
        print("       Log in first, then re-run. For an isolated client session:")
        print("         AZURE_CONFIG_DIR=~/.eptura az login")
        print("       …then run with: --config-dir ~/.eptura")
        if stderr:
            print(f"       ({stderr[:160]})")
        sys.exit(1)
    return account


def get_subscriptions() -> list[dict]:
    result = az(["account", "list", "--all"])
    return [s for s in (result or []) if s.get("state") == "Enabled"]


# ── SKU helpers ───────────────────────────────────────────────────────────────

def sku_label(sku: dict) -> str:
    tier = sku.get("tier") or sku.get("name") or "Unknown"
    size = sku.get("size") or sku.get("name") or ""
    return f"{tier} ({size})" if size and size not in tier else tier


def is_free_tier(sku: dict) -> bool:
    tier = (sku.get("tier") or "").lower()
    name = (sku.get("name") or "").lower()
    if any(tok in tier for tok in FREE_TIER_TOKENS):
        return True
    return name in FREE_SKU_NAMES


def is_function_plan(plan: dict) -> bool:
    kind = (plan.get("kind") or "").lower()
    tier = ((plan.get("sku") or {}).get("tier") or "").lower()
    return "functionapp" in kind or "elastic" in kind or tier in ("dynamic", "elasticpremium")


def is_metric_candidate(plan: dict) -> bool:
    """Dedicated plan with at least one app — the only kind worth right-sizing."""
    sku = plan.get("sku") or {}
    if is_free_tier(sku) or is_function_plan(plan):
        return False
    return (plan.get("numberOfSites", 0) or 0) >= 1


# ── Plan listing ──────────────────────────────────────────────────────────────

def list_plans(sub_id: str) -> list[dict]:
    plans = az(["appservice", "plan", "list"], subscription_id=sub_id) or []
    seen: set[str] = set()
    unique: list[dict] = []
    for p in plans:
        pid = (p.get("id") or "").lower()
        if pid and pid not in seen:
            seen.add(pid)
            unique.append(p)
    return unique


# ── Metrics ───────────────────────────────────────────────────────────────────

def _metric_peak(metric_obj: dict) -> float | None:
    """Highest 'maximum' datapoint across all timeseries of one metric (or None)."""
    peak: float | None = None
    for ts in metric_obj.get("timeseries", []) or []:
        for d in ts.get("data", []) or []:
            v = d.get("maximum")
            if v is None:
                continue
            if peak is None or v > peak:
                peak = float(v)
    return peak


def get_plan_peaks(plan_id: str, sub_id: str, start: str, end: str) -> dict[str, float | None]:
    """One call → plan-level peak CPU and memory % for the window."""
    res = az(
        [
            "monitor", "metrics", "list",
            "--resource", plan_id,
            "--metric", "CpuPercentage", "MemoryPercentage",
            "--aggregation", "Maximum",
            "--interval", INTERVAL,
            "--start-time", start,
            "--end-time", end,
        ],
        subscription_id=sub_id,
        is_metric=True,
    )
    peaks: dict[str, float | None] = {"CpuPercentage": None, "MemoryPercentage": None}
    if not res:
        return peaks
    for m in res.get("value", []) or []:
        name = ((m.get("name") or {}).get("value"))
        if name in peaks:
            peaks[name] = _metric_peak(m)
    return peaks


# ── Phase 1: discovery ────────────────────────────────────────────────────────

def discover_subscription(sub: dict) -> dict:
    sub_id, sub_name = sub["id"], sub["name"]
    LOG.log(f"[{sub_name}] listing plans …")
    plans = list_plans(sub_id)
    candidates: list[dict] = []
    for plan in plans:
        if not is_metric_candidate(plan):
            continue
        sku = plan.get("sku") or {}
        candidates.append({
            "sub_id":           sub_id,
            "sub_name":         sub_name,
            "resource_group":   plan.get("resourceGroup") or "",
            "plan_name":        plan.get("name") or "",
            "location":         plan.get("location") or "",
            "sku":              sku_label(sku),
            "sku_name":         sku.get("name") or "",
            "sku_tier":         sku.get("tier") or "Unknown",
            "sku_size":         sku.get("size") or "",
            "capacity":         sku.get("capacity") or 0,     # instance count
            "num_sites":        plan.get("numberOfSites", 0) or 0,
            "plan_resource_id": plan.get("id") or "",
            "cpu_peak":         None,
            "mem_peak":         None,
        })
    LOG.log(f"[{sub_name}] {len(plans)} plan(s), {len(candidates)} dedicated candidate(s)")
    return {"sub_id": sub_id, "sub_name": sub_name,
            "total_plans": len(plans), "candidates": candidates}


# ── Flagging ──────────────────────────────────────────────────────────────────

def flag_reason(cpu: float | None, mem: float | None, thr: float) -> str | None:
    """BOTH_LOW / CPU_LOW / MEM_LOW / NO_DATA / None (not flagged)."""
    if cpu is None and mem is None:
        return "NO_DATA"
    cpu_low = cpu is not None and cpu < thr
    mem_low = mem is not None and mem < thr
    if cpu_low and mem_low:
        return "BOTH_LOW"
    if cpu_low:
        return "CPU_LOW"
    if mem_low:
        return "MEM_LOW"
    return None


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE  = "1F4E79"
_RED   = "FFC7CE"   # BOTH_LOW — strongest candidate
_AMBER = "FFE0B2"   # CPU_LOW / MEM_LOW
_GREY  = "D9D9D9"   # NO_DATA / headers


def _header(ws):
    f = Font(bold=True, color="FFFFFF", size=11)
    fill = PatternFill("solid", fgColor=_BLUE)
    thin = Side(style="thin")
    b = Border(left=thin, right=thin, top=thin, bottom=thin)
    for c in ws[1]:
        c.font, c.fill, c.border = f, fill, b
        c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 22


def _row_fill(ws, rownum, fill):
    thin = Side(style="thin")
    b = Border(left=thin, right=thin, top=thin, bottom=thin)
    for c in ws[rownum]:
        c.border = b
        c.fill = fill
        c.alignment = Alignment(wrap_text=True, vertical="center")


def _widths(ws, widths):
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


def _fmt(v: float | None) -> Any:
    return round(v, 1) if v is not None else "n/a"


def build_excel(sub_summaries: list[dict], candidates: list[dict],
                output_path: str, account: dict, thr: float,
                period_label: str) -> None:
    wb = openpyxl.Workbook()

    flagged = [c for c in candidates if c["flag"] and c["flag"] != "NO_DATA"]
    no_data = [c for c in candidates if c["flag"] == "NO_DATA"]

    # severity order for sorting flagged plans
    sev = {"BOTH_LOW": 0, "CPU_LOW": 1, "MEM_LOW": 2}

    # ── Sheet 1: Summary ──────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    ws.append(["Over-Provisioned App Service Plan Report"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID", account.get("tenantId", "")])
    ws.append(["Active account", account.get("name", "")])
    ws.append(["Metric window", period_label])
    ws.append(["Flag threshold", f"peak < {thr:g}%"])
    ws.append([])

    n_both = sum(1 for c in flagged if c["flag"] == "BOTH_LOW")
    n_cpu  = sum(1 for c in flagged if c["flag"] == "CPU_LOW")
    n_mem  = sum(1 for c in flagged if c["flag"] == "MEM_LOW")
    ws.append(["HEADLINE", ""])
    ws.append(["Dedicated plans scanned", len(candidates)])
    ws.append(["Flagged (right-size candidates)", len(flagged)])
    ws.append([f"  BOTH_LOW  (CPU & Mem < {thr:g}%)", n_both])
    ws.append([f"  CPU_LOW   (CPU < {thr:g}% only)", n_cpu])
    ws.append([f"  MEM_LOW   (Mem < {thr:g}% only)", n_mem])
    ws.append(["No metric data (could not evaluate)", len(no_data)])
    ws.append([])

    ws.append(["Per-subscription breakdown"])
    head_row = ws.max_row + 1
    ws.append(["Subscription", "Total Plans", "Scanned (dedicated)", "Flagged"])
    for c in ws[head_row + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)

    by_sub: dict[str, dict] = defaultdict(lambda: {"total": 0, "scanned": 0, "flagged": 0})
    for s in sub_summaries:
        by_sub[s["sub_name"]]["total"] = s["total_plans"]
    for c in candidates:
        d = by_sub[c["sub_name"]]
        d["scanned"] += 1
        if c["flag"] and c["flag"] != "NO_DATA":
            d["flagged"] += 1
    for sub, d in sorted(by_sub.items(), key=lambda x: -x[1]["flagged"]):
        ws.append([sub, d["total"], d["scanned"], d["flagged"]])
    _widths(ws, [46, 14, 20, 12])

    # ── Sheet 2: Flagged Plans ────────────────────────────────────────────────
    ws2 = wb.create_sheet("Flagged Plans")
    ws2.append(["Flag", "Subscription", "Resource Group", "Plan Name", "Location",
                "SKU Name", "Tier", "Size", "Instances", "Apps",
                "CPU Peak %", "Mem Peak %", "Plan Resource ID"])
    _header(ws2)
    for c in sorted(flagged, key=lambda x: (sev.get(x["flag"], 9),
                                            x["cpu_peak"] if x["cpu_peak"] is not None else 999)):
        ws2.append([
            c["flag"], c["sub_name"], c["resource_group"], c["plan_name"], c["location"],
            c["sku_name"], c["sku_tier"], c["sku_size"], c["capacity"], c["num_sites"],
            _fmt(c["cpu_peak"]), _fmt(c["mem_peak"]), c["plan_resource_id"],
        ])
        _row_fill(ws2, ws2.max_row, PatternFill("solid", fgColor=_RED if c["flag"] == "BOTH_LOW" else _AMBER))
    _widths(ws2, [10, 28, 24, 32, 16, 14, 16, 10, 10, 7, 11, 11, 86])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    # ── Sheet 3: All Plans Scanned (evidence) ─────────────────────────────────
    ws3 = wb.create_sheet("All Plans Scanned")
    ws3.append(["Flag", "Subscription", "Resource Group", "Plan Name", "Location",
                "SKU Name", "Tier", "Size", "Instances", "Apps",
                "CPU Peak %", "Mem Peak %", "Plan Resource ID"])
    _header(ws3)
    for c in sorted(candidates, key=lambda x: (x["sub_name"], x["plan_name"])):
        ws3.append([
            c["flag"] or "OK", c["sub_name"], c["resource_group"], c["plan_name"], c["location"],
            c["sku_name"], c["sku_tier"], c["sku_size"], c["capacity"], c["num_sites"],
            _fmt(c["cpu_peak"]), _fmt(c["mem_peak"]), c["plan_resource_id"],
        ])
        if c["flag"] == "BOTH_LOW":
            _row_fill(ws3, ws3.max_row, PatternFill("solid", fgColor=_RED))
        elif c["flag"] in ("CPU_LOW", "MEM_LOW"):
            _row_fill(ws3, ws3.max_row, PatternFill("solid", fgColor=_AMBER))
        elif c["flag"] == "NO_DATA":
            _row_fill(ws3, ws3.max_row, PatternFill("solid", fgColor=_GREY))
    _widths(ws3, [10, 28, 24, 32, 16, 14, 16, 10, 10, 7, 11, 11, 86])
    ws3.freeze_panes = "A2"
    if ws3.max_row > 1:
        ws3.auto_filter.ref = ws3.dimensions

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── Date window: last full calendar month ─────────────────────────────────────

def last_calendar_month(now: datetime) -> tuple[str, str, str]:
    """Return (start_iso, end_iso, label) for the previous full calendar month."""
    first_this = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    end_dt   = first_this                                   # exclusive end
    start_dt = (first_this - timedelta(days=1)).replace(day=1)
    start = start_dt.strftime("%Y-%m-%dT00:00:00Z")
    end   = end_dt.strftime("%Y-%m-%dT00:00:00Z")
    label = start_dt.strftime("%B %Y")
    return start, end, label


def current_month_to_date(now: datetime) -> tuple[str, str, str]:
    """Return (start_iso, end_iso, label) for the current month up to 'now'."""
    start_dt = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    start = start_dt.strftime("%Y-%m-%dT00:00:00Z")
    end   = now.strftime("%Y-%m-%dT%H:%M:%SZ")             # up to the current moment
    label = start_dt.strftime("%B %Y") + " (MTD)"
    return start, end, label


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Flag over-provisioned App Service Plans by monthly peak CPU/memory.")
    p.add_argument("--test", action="store_true",
                   help="Run on a SINGLE subscription (the one with the most plans).")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID.")
    p.add_argument("--this-month", action="store_true",
                   help="Measure the CURRENT month so far (month-to-date) instead of "
                        "the last full calendar month. Peak may be slightly understated "
                        "early in the month (fewer hours to hit a peak).")
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD,
                   help=f"Peak %% below which a metric counts as low (default {DEFAULT_THRESHOLD:g}).")
    p.add_argument("--output", default=None, help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Path to a client's isolated Azure CLI config dir (e.g. ~/.eptura).")
    return p.parse_args()


def select_subscriptions(args, subs: list[dict]) -> list[dict]:
    if args.sub:
        match = [s for s in subs if args.sub.lower() in (s["name"].lower(), s["id"].lower())]
        if not match:
            match = [s for s in subs if args.sub.lower() in s["name"].lower()]
        if not match:
            print(f"ERROR: no subscription matched '{args.sub}'.")
            sys.exit(1)
        return match[:1]
    if args.test:
        LOG.log("TEST MODE: probing plan counts to pick the richest subscription …")
        counts: list[tuple[int, dict]] = []
        with ThreadPoolExecutor(max_workers=MAX_SUB_WORKERS) as ex:
            futs = {ex.submit(lambda s: len(list_plans(s["id"])), s): s for s in subs}
            for fut in as_completed(futs):
                counts.append((fut.result(), futs[fut]))
        counts.sort(key=lambda x: -x[0])
        chosen = counts[0][1]
        LOG.log(f"TEST MODE: selected '{chosen['name']}' ({counts[0][0]} plans)")
        return [chosen]
    return subs


def main() -> None:
    global _AZURE_CONFIG_DIR
    args = parse_args()

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            print(f"ERROR: --config-dir '{args.config_dir}' does not exist or is not a directory.")
            sys.exit(1)
        _AZURE_CONFIG_DIR = cfg
        LOG.log(f"Using client config dir: {cfg}")
    else:
        LOG.log("Using default Azure CLI session (no --config-dir given).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")

    now_utc = datetime.now(timezone.utc)
    if args.this_month:
        start, end, period_label = current_month_to_date(now_utc)
    else:
        start, end, period_label = last_calendar_month(now_utc)
    LOG.log(f"Metric window: {start} → {end}  ({period_label})")
    LOG.log(f"Flag threshold: peak < {args.threshold:g}%")

    subs = get_subscriptions()
    if not subs:
        print("No enabled subscriptions found.")
        sys.exit(1)
    LOG.log(f"Found {len(subs)} enabled subscription(s).")

    subs = select_subscriptions(args, subs)
    single = args.test or args.sub is not None
    if single:
        LOG.log(f"Running on 1 subscription: {subs[0]['name']}")

    # ── Phase 1: discovery ───────────────────────────────────────────────────
    LOG.log(f"\n=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s): s for s in subs}
        for fut in as_completed(futs):
            try:
                res = fut.result()
                sub_summaries.append(res)
                candidates.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{futs[fut]['name']}]: {exc}")
    LOG.log(f"Phase 1 done — {len(candidates)} dedicated plan(s) to measure.")

    # ── Phase 2: metric fetch — one call per plan ────────────────────────────
    if candidates:
        LOG.log(f"\n=== Phase 2: Metrics — {len(candidates)} plan(s) "
                f"({MAX_METRIC_WORKERS} in parallel) ===")
        done = [0]
        done_lock = threading.Lock()

        def fetch(cand: dict) -> None:
            peaks = get_plan_peaks(cand["plan_resource_id"], cand["sub_id"], start, end)
            cand["cpu_peak"] = peaks["CpuPercentage"]
            cand["mem_peak"] = peaks["MemoryPercentage"]
            with done_lock:
                done[0] += 1
                if done[0] % 25 == 0 or done[0] == len(candidates):
                    LOG.log(f"  measured {done[0]}/{len(candidates)} plan(s)")

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            futs = {ex.submit(fetch, c): c for c in candidates}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR metrics {futs[fut]['plan_name']}: {exc}")
        LOG.log("Phase 2 done.")
    else:
        LOG.log("\nNo dedicated plans — skipping metric fetch.")

    # ── Flag ─────────────────────────────────────────────────────────────────
    for c in candidates:
        c["flag"] = flag_reason(c["cpu_peak"], c["mem_peak"], args.threshold)

    flagged = [c for c in candidates if c["flag"] and c["flag"] != "NO_DATA"]
    no_data = [c for c in candidates if c["flag"] == "NO_DATA"]

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Dedicated plans scanned : {len(candidates)}")
    LOG.log(f"  flagged (right-size)  : {len(flagged)}")
    LOG.log(f"    BOTH_LOW            : {sum(1 for c in flagged if c['flag']=='BOTH_LOW')}")
    LOG.log(f"    CPU_LOW             : {sum(1 for c in flagged if c['flag']=='CPU_LOW')}")
    LOG.log(f"    MEM_LOW             : {sum(1 for c in flagged if c['flag']=='MEM_LOW')}")
    LOG.log(f"  no metric data        : {len(no_data)}")

    # ── Output ───────────────────────────────────────────────────────────────
    tenant = (account.get("tenantId") or "tenant")[:8]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag = "TEST_" if single else ""
    if _AZURE_CONFIG_DIR:
        client = os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") or tenant
    else:
        client = tenant
    out = args.output or f"overprovisioned_{tag}{client}_{ts}.xlsx"
    build_excel(sub_summaries, candidates, out, account, args.threshold, period_label)

    # Console table of strongest candidates
    sev = {"BOTH_LOW": 0, "CPU_LOW": 1, "MEM_LOW": 2}
    top = sorted(flagged, key=lambda x: (sev.get(x["flag"], 9),
                                         x["cpu_peak"] if x["cpu_peak"] is not None else 999))[:25]
    if top:
        LOG.log("")
        LOG.log(f"{'Flag':<9} {'Plan':<32} {'SKU':<20} {'CPU%':>6} {'Mem%':>6}  Sub")
        LOG.log("-" * 100)
        for c in top:
            LOG.log(f"{c['flag']:<9} {c['plan_name']:<32} {c['sku']:<20} "
                    f"{_fmt(c['cpu_peak']):>6} {_fmt(c['mem_peak']):>6}  {c['sub_name'][:32]}")


if __name__ == "__main__":
    main()
