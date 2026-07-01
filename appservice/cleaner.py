#!/usr/bin/env python3
"""
empty_plan_finder.py

Finds App Service Plans that are wasting money across an Azure tenant and reports
their ACTUAL billed cost from Cost Management.

WHY PLANS, NOT APPS
-------------------
Azure bills the App Service PLAN (Microsoft.Web/serverFarms), never the individual
apps. A plan keeps charging at its full hourly rate whether it has 0 apps, 1 app,
or 20 apps — and whether those apps are Running or Stopped. The only way to stop
the charge is to DELETE the plan. So the money is found at the plan level.

PLAN CATEGORIES
---------------
  EMPTY       – numberOfSites == 0. Nothing runs on it. 100% waste. Delete now.
  FULLY_IDLE  – has apps but every one is Stopped. Safe to delete plan + apps.
  (PARTIAL / ACTIVE plans are NOT reported — deleting them saves nothing because
   a running app still needs the plan.)

PERFORMANCE
-----------
  * numberOfSites comes free in `az appservice plan list` — no per-plan app calls
    are needed to find EMPTY plans.
  * Free / Shared / Consumption tiers cost nothing, so we never query Cost
    Management for them.
  * Cost Management is only queried for PAID, wasted plans — a small fraction of
    the estate.

GENERIC / MULTI-CLIENT
----------------------
  * No hardcoded subscriptions, currency, tiers, or thresholds.
  * Uses whatever `az` session is currently active (interactive login or service
    principal — it does not care which). Just `az login` to the client's tenant
    and run.
  * Currency is auto-detected from Cost Management.

USAGE
-----
  az login                              # or az login --service-principal ...
  python3 empty_plan_finder.py          # full tenant scan
  python3 empty_plan_finder.py --test   # single subscription, end to end (fast)
  python3 empty_plan_finder.py --sub "UK_PaaS_Production"   # one named sub
  python3 empty_plan_finder.py --include-stopped           # also FULLY_IDLE plans

RATE LIMITS HONOURED (Azure docs)
---------------------------------
  Cost Management : 20 calls/min/tenant · 4 calls/min/subscription
  ARM reads       : 15 000/hr/subscription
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

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_SUB_WORKERS  = 8    # parallel subscription discovery (ARM reads)
MAX_COST_WORKERS = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM    = 20   # 20 calls/min across whole tenant (Azure hard limit)
CM_SUB_RPM       = 4    # 4 calls/min per subscription (Azure hard limit)
MAX_RETRIES      = 6
RETRY_BASE_SEC   = 15.0

# Tiers that never carry a fixed charge — never worth a Cost Management call.
# Matched case-insensitively as substrings against the SKU tier and name.
FREE_TIER_TOKENS = {"free", "shared", "dynamic"}      # Dynamic = Functions Consumption
FREE_SKU_NAMES   = {"f1", "d1", "y1"}                 # F1/D1 shared, Y1 consumption
# ─────────────────────────────────────────────────────────────────────────────

# Per-client az session isolation. When --config-dir is given, every az call runs
# against that client's isolated Azure CLI config dir (AZURE_CONFIG_DIR). Set once
# at startup before any threads spawn, then read-only — safe to share across threads.
_AZURE_CONFIG_DIR: str | None = None


def _az_env() -> dict[str, str] | None:
    """Build the environment for az subprocesses, injecting AZURE_CONFIG_DIR if set."""
    if not _AZURE_CONFIG_DIR:
        return None  # inherit the parent env (default session)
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
                self._tokens = min(
                    self._capacity, self._tokens + (now - self._last) * self._rate
                )
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait = (1.0 - self._tokens) / self._rate
            time.sleep(wait + random.uniform(0.0, 0.5))


_cm_global_limiter = TokenBucket(rate_per_sec=CM_TENANT_RPM / 60, burst=2)
_cm_sub_limiters:  dict[str, TokenBucket] = {}
_cm_sub_lock       = threading.Lock()


def _sub_cm_limiter(sub_id: str) -> TokenBucket:
    with _cm_sub_lock:
        if sub_id not in _cm_sub_limiters:
            _cm_sub_limiters[sub_id] = TokenBucket(rate_per_sec=CM_SUB_RPM / 60, burst=1)
        return _cm_sub_limiters[sub_id]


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


def az(args: list[str], subscription_id: str | None = None, is_cm: bool = False) -> Any:
    """Run az with backoff retry on throttling. is_cm=True honours CM rate limiters."""
    if is_cm:
        _cm_global_limiter.acquire()
        if subscription_id:
            _sub_cm_limiter(subscription_id).acquire()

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
        if is_cm:
            _cm_global_limiter.acquire()
            if subscription_id:
                _sub_cm_limiter(subscription_id).acquire()

    LOG.log(f"  ERROR: gave up after {MAX_RETRIES} retries — {args[:3]}")
    return None


# ── Auth / session ────────────────────────────────────────────────────────────

def ensure_logged_in() -> dict:
    """Confirm an az session exists. Returns the active account, or exits."""
    account, stderr = _run_az(["account", "show"])
    if not account:
        where = f"in config dir '{_AZURE_CONFIG_DIR}'" if _AZURE_CONFIG_DIR else "in the default session"
        print(f"ERROR: no active Azure session {where}.")
        print("       Log in first, then re-run. For an isolated client session:")
        print("         AZURE_CONFIG_DIR=~/.eptura az login")
        print("         AZURE_CONFIG_DIR=~/.eptura az login --service-principal -u <id> -p <secret> --tenant <tenant>")
        print("       …then run this script with: --config-dir ~/.eptura")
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
    """True if the plan's SKU carries no fixed charge (never worth a CM query)."""
    tier = (sku.get("tier") or "").lower()
    name = (sku.get("name") or "").lower()
    if any(tok in tier for tok in FREE_TIER_TOKENS):
        return True
    if name in FREE_SKU_NAMES:
        return True
    return False


def is_function_plan(plan: dict) -> bool:
    kind = (plan.get("kind") or "").lower()
    tier = ((plan.get("sku") or {}).get("tier") or "").lower()
    return "functionapp" in kind or "elastic" in kind or tier in ("dynamic", "elasticpremium")


# ── Plan listing ──────────────────────────────────────────────────────────────

def list_plans(sub_id: str) -> list[dict]:
    """List App Service Plans in a subscription, deduplicated by resource ID."""
    plans = az(["appservice", "plan", "list"], subscription_id=sub_id) or []
    seen: set[str] = set()
    unique: list[dict] = []
    for p in plans:
        pid = (p.get("id") or "").lower()
        if pid and pid not in seen:
            seen.add(pid)
            unique.append(p)
    return unique


def list_stopped_apps_on_plan_subs(sub_id: str) -> dict[str, list[dict]]:
    """
    Only needed when --include-stopped is set: map plan_id -> [apps] so we can
    tell FULLY_IDLE (all apps stopped) from PARTIAL/ACTIVE. Single webapp list call.
    """
    apps = az(["webapp", "list"], subscription_id=sub_id) or []
    seen: set[str] = set()
    by_plan: dict[str, list[dict]] = defaultdict(list)
    for a in apps:
        aid = (a.get("id") or "").lower()
        if aid in seen:
            continue
        seen.add(aid)
        plan_id = (a.get("serverFarmId") or a.get("appServicePlanId") or "").lower()
        if plan_id:
            by_plan[plan_id].append(a)
    return dict(by_plan)


# ── Cost Management ───────────────────────────────────────────────────────────

def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """
    ONE Cost Management call returns the actual billed cost of EVERY App Service
    Plan in the subscription, grouped by ResourceId. This replaces one-call-per-plan
    (which throttles and takes hours) with a single ~6s call per subscription.

    Returns {resource_id_lower: (cost, currency)}.
    """
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {
                "dimensions": {
                    "name": "ResourceType",
                    "operator": "In",
                    "values": ["Microsoft.Web/serverFarms", "microsoft.web/serverfarms"],
                }
            },
        },
    }
    result = az(
        [
            "rest", "--method", "POST",
            "--url", (
                f"https://management.azure.com/subscriptions/{sub_id}"
                "/providers/Microsoft.CostManagement/query?api-version=2023-11-01"
            ),
            "--body", json.dumps(body),
        ],
        subscription_id=sub_id,
        is_cm=True,
    )
    out: dict[str, tuple[float, str]] = {}
    if not result:
        return out
    props = result.get("properties", {})
    rows  = props.get("rows", [])
    cols  = [c["name"] for c in props.get("columns", [])]
    if not rows or not cols:
        return out
    ci = cols.index("Cost") if "Cost" in cols else 0
    ri = cols.index("ResourceId") if "ResourceId" in cols else None
    ui = cols.index("Currency") if "Currency" in cols else None
    if ri is None:
        return out
    for row in rows:
        rid = str(row[ri]).lower()
        if not rid:
            continue
        cost = round(float(row[ci]), 4)
        cur  = str(row[ui]) if ui is not None else "N/A"
        # A resource can appear on multiple rows (e.g. per currency) — sum them
        if rid in out:
            out[rid] = (round(out[rid][0] + cost, 4), cur)
        else:
            out[rid] = (cost, cur)
    return out


# ── Phase 1: discovery + classification ──────────────────────────────────────

def discover_subscription(sub: dict, include_stopped: bool) -> dict:
    """List plans for a sub and classify each as EMPTY / FULLY_IDLE candidate."""
    sub_id, sub_name = sub["id"], sub["name"]
    LOG.log(f"[{sub_name}] listing plans …")
    plans = list_plans(sub_id)

    # Only fetch apps if we need to detect FULLY_IDLE (all-stopped) plans.
    apps_by_plan: dict[str, list[dict]] = {}
    if include_stopped:
        apps_by_plan = list_stopped_apps_on_plan_subs(sub_id)

    candidates: list[dict] = []
    tier_counter: dict[str, int] = defaultdict(int)
    empty_total = 0

    for plan in plans:
        sku   = plan.get("sku") or {}
        n     = plan.get("numberOfSites", 0) or 0
        tier  = (sku.get("tier") or "Unknown")
        tier_counter[tier] += 1

        category = None
        running = stopped = 0

        if n == 0:
            category = "EMPTY"
            empty_total += 1
        elif include_stopped:
            apps = apps_by_plan.get((plan.get("id") or "").lower(), [])
            if apps:
                stopped = sum(1 for a in apps if (a.get("state") or "").lower() in ("stopped", "disabled"))
                running = len(apps) - stopped
                # SAFETY GUARD: `az webapp list` returns Web apps only — NOT
                # Function apps or deployment slots. If numberOfSites is higher
                # than the web apps we can see, something else (a function app or
                # a slot) lives on this plan. We must NOT call it FULLY_IDLE,
                # because deleting the plan could kill a running function app.
                fully_accounted = (len(apps) == n)
                if running == 0 and stopped > 0 and fully_accounted:
                    category = "FULLY_IDLE"

        if category is None:
            continue  # active / partial — not wasted

        candidates.append({
            "sub_id":           sub_id,
            "sub_name":         sub_name,
            "resource_group":   plan.get("resourceGroup") or "",
            "plan_name":        plan.get("name") or "",
            "location":         plan.get("location") or "",
            "sku":              sku_label(sku),
            "sku_tier":         tier,
            "is_free":          is_free_tier(sku),
            "is_function":      is_function_plan(plan),
            "category":         category,
            "num_sites":        n,
            "running_apps":     running,
            "stopped_apps":     stopped,
            "plan_resource_id": plan.get("id") or "",
            "cost":             0.0,
            "currency":         "N/A",
        })

    LOG.log(
        f"[{sub_name}] {len(plans)} plan(s), {empty_total} empty, "
        f"{len(candidates)} candidate(s)"
    )
    return {"sub_id": sub_id, "sub_name": sub_name,
            "total_plans": len(plans), "tier_counter": dict(tier_counter),
            "candidates": candidates}


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE   = "1F4E79"
_RED    = "FFC7CE"   # paid empty — money
_GREY   = "D9D9D9"   # free empty — clutter
_AMBER  = "FFE0B2"   # fully idle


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


def _widths(ws, ws_widths):
    for i, w in enumerate(ws_widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


def build_excel(sub_summaries: list[dict], candidates: list[dict],
                output_path: str, account: dict, days: int) -> None:
    wb = openpyxl.Workbook()

    paid    = [c for c in candidates if c["cost"] > 0]    # genuinely billing money
    free    = [c for c in candidates if c["cost"] <= 0]   # no cost (free tier / £0)
    factor  = 365.0 / days  # window cost -> annual

    # ── Sheet 1: Summary ──────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    ws.append(["Empty / Idle App Service Plan Report"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID", account.get("tenantId", "")])
    ws.append(["Active account", account.get("name", "")])
    ws.append(["Cost window", f"Last {days} days"])
    ws.append([])

    total_cost = sum(c["cost"] for c in paid)
    currency = next((c["currency"] for c in paid if c["currency"] not in ("N/A", "")), "N/A")
    ws.append(["HEADLINE", ""])
    ws.append(["Candidate plans (deletable)", len(candidates)])
    ws.append(["  Paid empty/idle plans (real cost)", len(paid)])
    ws.append(["  Free/Shared empty plans (clutter, no cost)", len(free)])
    ws.append([f"Total wasted cost (last {days}d)", round(total_cost, 2), currency])
    ws.append(["Projected annual waste", round(total_cost * factor, 2), currency])
    ws.append([])

    ws.append(["Per-subscription breakdown"])
    head_row = ws.max_row + 1
    ws.append(["Subscription", "Total Plans", "Candidate Plans",
               "Paid Empty/Idle", f"Cost (last {days}d)", "Annual Cost", "Currency"])
    for c in ws[head_row + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)

    by_sub: dict[str, dict] = defaultdict(lambda: {"total": 0, "cand": 0, "paid": 0, "cost": 0.0, "cur": "N/A"})
    for s in sub_summaries:
        by_sub[s["sub_name"]]["total"] = s["total_plans"]
    for c in candidates:
        d = by_sub[c["sub_name"]]
        d["cand"] += 1
        if c["cost"] > 0:
            d["paid"] += 1
            d["cost"] += c["cost"]
            if c["currency"] not in ("N/A", ""):
                d["cur"] = c["currency"]
    for sub, d in sorted(by_sub.items(), key=lambda x: -x[1]["cost"]):
        ws.append([sub, d["total"], d["cand"], d["paid"],
                   round(d["cost"], 2), round(d["cost"] * factor, 2), d["cur"]])
    _widths(ws, [44, 12, 16, 16, 16, 14, 10])

    # ── Sheet 2: Paid Empty/Idle Plans (the money) ────────────────────────────
    ws2 = wb.create_sheet("Wasted Paid Plans")
    ws2.append(["Category", "Subscription", "Resource Group", "Plan Name", "Location",
                "SKU / Tier", "Type", "Apps", "Stopped",
                f"Cost (last {days}d)", "Annual Cost", "Currency", "Plan Resource ID"])
    _header(ws2)
    for c in sorted(paid, key=lambda x: -x["cost"]):
        ws2.append([
            c["category"], c["sub_name"], c["resource_group"], c["plan_name"],
            c["location"], c["sku"], "Function" if c["is_function"] else "Web",
            c["num_sites"], c["stopped_apps"],
            round(c["cost"], 2), round(c["cost"] * factor, 2), c["currency"],
            c["plan_resource_id"],
        ])
        _row_fill(ws2, ws2.max_row, PatternFill("solid", fgColor=_AMBER if c["category"] == "FULLY_IDLE" else _RED))
    _widths(ws2, [12, 28, 26, 32, 16, 22, 10, 7, 8, 16, 14, 10, 86])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    # ── Sheet 3: Free/Shared Empty Plans (clutter) ────────────────────────────
    ws3 = wb.create_sheet("Free Empty Plans")
    ws3.append(["Category", "Subscription", "Resource Group", "Plan Name",
                "Location", "SKU / Tier", "Type", "Plan Resource ID"])
    _header(ws3)
    for c in sorted(free, key=lambda x: (x["sub_name"], x["plan_name"])):
        ws3.append([c["category"], c["sub_name"], c["resource_group"], c["plan_name"],
                    c["location"], c["sku"], "Function" if c["is_function"] else "Web",
                    c["plan_resource_id"]])
        _row_fill(ws3, ws3.max_row, PatternFill("solid", fgColor=_GREY))
    _widths(ws3, [12, 28, 26, 32, 16, 22, 10, 86])
    ws3.freeze_panes = "A2"
    if ws3.max_row > 1:
        ws3.auto_filter.ref = ws3.dimensions

    # ── Sheet 4: SKU breakdown ────────────────────────────────────────────────
    ws4 = wb.create_sheet("SKU Breakdown")
    ws4.append(["SKU / Tier", "Wasted Plans", f"Cost (last {days}d)", "Annual Cost", "Currency"])
    _header(ws4)
    by_sku: dict[str, dict] = defaultdict(lambda: {"n": 0, "cost": 0.0, "cur": "N/A"})
    for c in candidates:
        d = by_sku[c["sku"]]
        d["n"] += 1
        d["cost"] += c["cost"]
        if c["currency"] not in ("N/A", ""):
            d["cur"] = c["currency"]
    for sku, d in sorted(by_sku.items(), key=lambda x: -x[1]["cost"]):
        ws4.append([sku, d["n"], round(d["cost"], 2), round(d["cost"] * factor, 2), d["cur"]])
    _widths(ws4, [26, 14, 16, 14, 10])
    ws4.freeze_panes = "A2"

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Find empty/idle App Service Plans and their actual cost.")
    p.add_argument("--test", action="store_true",
                   help="Run end-to-end on a SINGLE subscription (fast output check).")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID (implies single-sub run).")
    p.add_argument("--empty-only", action="store_true",
                   help="Only report EMPTY plans (zero apps). Skips the per-sub webapp-list call. "
                        "By default the scan ALSO finds FULLY_IDLE plans (all apps stopped) — "
                        "that is where the real cost is.")
    p.add_argument("--days", type=int, default=30, help="Cost window in days (default 30).")
    p.add_argument("--output", default=None, help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Path to a client's isolated Azure CLI config dir (e.g. ~/.eptura). "
                        "All az calls run against that client's session. "
                        "If omitted, uses the default logged-in session.")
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
        # Pick the subscription with the most plans so the test has real data.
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

    # Per-client session isolation: point az at the client's config dir if given.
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

    now = datetime.now(timezone.utc)
    start_dt   = now - timedelta(days=args.days)
    start_date = start_dt.strftime("%Y-%m-%d")
    end_date   = now.strftime("%Y-%m-%d")
    LOG.log(f"Cost window: {start_date} → {end_date} ({args.days} days)")

    subs = get_subscriptions()
    if not subs:
        print("No enabled subscriptions found.")
        sys.exit(1)
    LOG.log(f"Found {len(subs)} enabled subscription(s).")

    subs = select_subscriptions(args, subs)
    single = args.test or args.sub is not None
    if single:
        LOG.log(f"Running on {len(subs)} subscription: {subs[0]['name']}")

    # ── Phase 1: discovery + classification ──────────────────────────────────
    LOG.log(f"\n=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        include_stopped = not args.empty_only
        futs = {ex.submit(discover_subscription, s, include_stopped): s for s in subs}
        for fut in as_completed(futs):
            try:
                res = fut.result()
                sub_summaries.append(res)
                candidates.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{futs[fut]['name']}]: {exc}")

    LOG.log(
        f"Phase 1 done — {len(candidates)} candidate plan(s) "
        f"(EMPTY + FULLY_IDLE) across {len(sub_summaries)} sub(s)"
    )

    # ── Phase 2: cost fetch — ONE grouped CM call per subscription ───────────
    # Rather than one call per plan (which throttles and takes hours), we make a
    # single grouped query per subscription that returns the cost of every plan.
    # Costs are applied to ALL candidates (empty Basic/Standard plans bill too).
    subs_with_candidates = sorted({c["sub_id"] for c in candidates})
    if subs_with_candidates:
        LOG.log(f"\n=== Phase 2: Cost fetch — 1 grouped call × {len(subs_with_candidates)} sub(s) "
                f"({MAX_COST_WORKERS} in parallel) ===")

        sub_name_by_id = {c["sub_id"]: c["sub_name"] for c in candidates}
        cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
        lock = threading.Lock()

        def fetch_map(sub_id: str) -> None:
            cmap = get_sub_cost_map(sub_id, start_date, end_date)
            with lock:
                cost_maps[sub_id] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sub_id,'')[:30]}] cost map → {len(cmap)} plan(s) priced")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs = {ex.submit(fetch_map, sid): sid for sid in subs_with_candidates}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost map {futs[fut][:8]}: {exc}")

        # Apply costs to every candidate from its subscription's map
        for c in candidates:
            cmap = cost_maps.get(c["sub_id"], {})
            cost, currency = cmap.get(c["plan_resource_id"].lower(), (0.0, "N/A"))
            c["cost"], c["currency"] = cost, currency
        LOG.log("Phase 2 done.")
    else:
        LOG.log("\nNo candidate plans — skipping cost fetch.")

    # Re-split by ACTUAL cost (data-driven) rather than SKU name heuristic:
    # a plan that genuinely bills money is "wasted cost" regardless of tier label.
    paid = [c for c in candidates if c["cost"] > 0]
    free = [c for c in candidates if c["cost"] <= 0]

    # ── Output ────────────────────────────────────────────────────────────────
    factor = 365.0 / args.days
    total_cost = sum(c["cost"] for c in paid)
    currency = next((c["currency"] for c in paid if c["currency"] not in ("N/A", "")), "N/A")

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Candidate (deletable) plans : {len(candidates)}")
    LOG.log(f"  paid (real cost)          : {len(paid)}")
    LOG.log(f"  free/shared (no cost)     : {len(free)}")
    LOG.log(f"Wasted cost  (last {args.days}d) : {total_cost:.2f} {currency}")
    LOG.log(f"Projected annual waste      : {total_cost * factor:.2f} {currency}")

    # Always write a report — even at £0 it is a dated proof-of-scan per client.
    tenant = (account.get("tenantId") or "tenant")[:8]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag = "TEST_" if single else ""
    # Prefer the client's config-dir name as the identifier (e.g. ~/.saurabh -> saurabh)
    if _AZURE_CONFIG_DIR:
        client = os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") or tenant
    else:
        client = tenant
    out = args.output or f"empty_plans_{tag}{client}_{ts}.xlsx"
    if not candidates:
        LOG.log("No empty/idle plans found — writing an empty proof-of-scan report.")
    build_excel(sub_summaries, candidates, out, account, args.days)

    # Console table of the costliest paid plans
    top = sorted(paid, key=lambda x: -x["cost"])[:25]
    if top:
        LOG.log("")
        LOG.log(f"{'Category':<11} {'Plan':<32} {'SKU':<20} {'Cost':>9} {'Annual':>10}  Sub")
        LOG.log("-" * 110)
        for c in top:
            LOG.log(f"{c['category']:<11} {c['plan_name']:<32} {c['sku']:<20} "
                    f"{c['cost']:>9.2f} {c['cost']*factor:>10.2f}  {c['sub_name'][:32]}")


if __name__ == "__main__":
    main()
