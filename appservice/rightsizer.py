#!/usr/bin/env python3
"""
rightsizer.py

Recommends DOWNSIZES for over-provisioned App Service Plans, grounded in real data:
  * Peak CPU & memory for the LAST FULL CALENDAR MONTH (Azure Monitor).
  * Capacity (cores / RAM) from a static, audited SKU catalog.
  * Actual billed cost from Cost Management.
  * Live unit-price ratio from the public Azure Retail Prices API.

It is the recommendation layer on top of overprovisioned.py — that script FLAGS,
this one RECOMMENDS A TARGET SKU and computes the saving. The two are independent;
this file does not modify or import the other.

THE MODEL (not guesswork)
-------------------------
Utilisation % is load ÷ capacity, so for a fixed workload it scales inversely with
capacity:

    projected_peak%  =  current_peak%  ×  (current_capacity / target_capacity)

applied SEPARATELY to CPU (vCPU cores) and memory (RAM GB). We walk the in-family
SKU ladder downward and pick the SMALLEST SKU where BOTH projected peaks stay at or
below the target (default 60%). The binding metric is whichever projects higher.

POLICY (locked)
---------------
  * IN-FAMILY ONLY      — P2v3→P1v3→P0v3, never cross tiers. No feature loss.
  * VERTICAL ONLY       — SKU size changes; instance count is never touched.
  * SAVING ANCHOR       — actual billed cost × (target_price / current_price). The
                          cost is real (Cost Management); only the RATIO comes from
                          the Retail Prices API, so reservations/discounts cancel.

GUARDRAILS
----------
  CPU-bound plans (high CPU peak) yield NO_SAFE_STEP — the binding metric demands a
  BIGGER SKU, so nothing is recommended. Family-floor SKUs → AT_FLOOR. Unknown SKUs →
  UNKNOWN_SKU (never a guessed capacity). Missing metric data → INSUFFICIENT_DATA.
  APP DENSITY: a smaller SKU has a lower per-instance app-density ceiling (e.g.
  P2v3=32 apps → P0v3=8). The downsize is gated so the target SKU's max_apps covers
  the plan's app count; if even one step down can't hold the apps → DENSITY_LIMIT.

WHY THE CATALOG IS HARDCODED
----------------------------
Azure has no reliable structured API for App Service SKU cores/RAM (the clean
Resource SKUs capabilities API is Compute/VMs only, and the Web SKUs endpoint does
not populate cores/memory). The numbers are stable and small, so they live in an
audited table below. PRICE, which is volatile and queryable, comes from the API.

USAGE
-----
  az login                                   # or AZURE_CONFIG_DIR=~/.eptura az login
  python3 rightsizer.py                       # full tenant, last calendar month
  python3 rightsizer.py --test                # single (richest) subscription
  python3 rightsizer.py --sub "Prod"          # one named subscription
  python3 rightsizer.py --threshold 30 --target 60
  python3 rightsizer.py --config-dir ~/.eptura
"""

import argparse
import json
import random
import subprocess
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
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
MAX_SUB_WORKERS    = 8
MAX_METRIC_WORKERS = 8
METRIC_SUB_RPM     = 180
MAX_COST_WORKERS   = 4
CM_TENANT_RPM      = 20
CM_SUB_RPM         = 4
MAX_RETRIES        = 6
RETRY_BASE_SEC     = 15.0

FREE_TIER_TOKENS = {"free", "shared", "dynamic"}
FREE_SKU_NAMES   = {"f1", "d1", "y1"}

DEFAULT_THRESHOLD = 30.0   # flag if a peak is below this
DEFAULT_TARGET    = 60.0   # aim the post-downsize peak at or below this
INTERVAL          = "PT1H"

# ── SKU catalog ───────────────────────────────────────────────────────────────
# cores = vCPU per instance, ram_gb = RAM per instance. family + rank define the
# in-family ladder (rank-1 is "one step smaller"). Capacity is NEVER inferred from
# metrics — this table is the only source.
# max_apps = recommended max number of apps per plan (the per-instance app-density
# ceiling; every app runs on every instance, so scaling out does NOT relieve it).
# None = doc states "bound by vCPU usage" or the SKU is undocumented → no density
# cap is enforced (we never guess a limit).
# source: Azure App Service pricing / docs (per-SKU cores, memory & app density).
# verified: 2026-06.
SKU_CATALOG: dict[str, dict] = {
    # Basic
    "B1":   {"family": "B",    "rank": 0, "cores": 1,  "ram_gb": 1.75, "max_apps": 8},
    "B2":   {"family": "B",    "rank": 1, "cores": 2,  "ram_gb": 3.5,  "max_apps": 16},
    "B3":   {"family": "B",    "rank": 2, "cores": 4,  "ram_gb": 7,    "max_apps": 32},
    # Standard
    "S1":   {"family": "S",    "rank": 0, "cores": 1,  "ram_gb": 1.75, "max_apps": 8},
    "S2":   {"family": "S",    "rank": 1, "cores": 2,  "ram_gb": 3.5,  "max_apps": 16},
    "S3":   {"family": "S",    "rank": 2, "cores": 4,  "ram_gb": 7,    "max_apps": 32},
    # Premium v2
    "P1V2": {"family": "Pv2",  "rank": 0, "cores": 1,  "ram_gb": 3.5,  "max_apps": 8},
    "P2V2": {"family": "Pv2",  "rank": 1, "cores": 2,  "ram_gb": 7,    "max_apps": 16},
    "P3V2": {"family": "Pv2",  "rank": 2, "cores": 4,  "ram_gb": 14,   "max_apps": 32},
    # Premium v3
    "P0V3": {"family": "Pv3",  "rank": 0, "cores": 1,  "ram_gb": 4,    "max_apps": 8},
    "P1V3": {"family": "Pv3",  "rank": 1, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "P2V3": {"family": "Pv3",  "rank": 2, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "P3V3": {"family": "Pv3",  "rank": 3, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    # Premium v3 memory-optimised
    "P1MV3": {"family": "Pmv3", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": 32},
    "P2MV3": {"family": "Pmv3", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": 64},
    "P3MV3": {"family": "Pmv3", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "P4MV3": {"family": "Pmv3", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "P5MV3": {"family": "Pmv3", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
    # Premium v4
    "P0V4": {"family": "Pv4",  "rank": 0, "cores": 1,  "ram_gb": 4,    "max_apps": 8},
    "P1V4": {"family": "Pv4",  "rank": 1, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "P2V4": {"family": "Pv4",  "rank": 2, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "P3V4": {"family": "Pv4",  "rank": 3, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    # Premium v4 memory-optimised
    "P1MV4": {"family": "Pmv4", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": 32},
    "P2MV4": {"family": "Pmv4", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": None},
    "P3MV4": {"family": "Pmv4", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "P4MV4": {"family": "Pmv4", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "P5MV4": {"family": "Pmv4", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
    # Isolated v2 (ASE)
    "I1V2": {"family": "Iv2",  "rank": 0, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "I2V2": {"family": "Iv2",  "rank": 1, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "I3V2": {"family": "Iv2",  "rank": 2, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    "I4V2": {"family": "Iv2",  "rank": 3, "cores": 16, "ram_gb": 64,   "max_apps": None},
    "I5V2": {"family": "Iv2",  "rank": 4, "cores": 32, "ram_gb": 128,  "max_apps": None},
    "I6V2": {"family": "Iv2",  "rank": 5, "cores": 64, "ram_gb": 256,  "max_apps": None},
    # Isolated v4 (ASEv4) — app density not published; no cap enforced
    "I1V4": {"family": "Iv4",  "rank": 0, "cores": 2,  "ram_gb": 8,    "max_apps": None},
    "I2V4": {"family": "Iv4",  "rank": 1, "cores": 4,  "ram_gb": 16,   "max_apps": None},
    "I3V4": {"family": "Iv4",  "rank": 2, "cores": 8,  "ram_gb": 32,   "max_apps": None},
    "I4V4": {"family": "Iv4",  "rank": 3, "cores": 16, "ram_gb": 64,   "max_apps": None},
    "I5V4": {"family": "Iv4",  "rank": 4, "cores": 32, "ram_gb": 128,  "max_apps": None},
    "I6V4": {"family": "Iv4",  "rank": 5, "cores": 64, "ram_gb": 256,  "max_apps": None},
    # Isolated v4 memory-optimised — app density not published; no cap enforced
    "I1MV4": {"family": "Imv4", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": None},
    "I2MV4": {"family": "Imv4", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": None},
    "I3MV4": {"family": "Imv4", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "I4MV4": {"family": "Imv4", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "I5MV4": {"family": "Imv4", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
}


def _norm(sku: str) -> str:
    """Normalise a SKU name so 'P2 v3', 'p2v3', 'P2V3' all collapse to 'P2V3'."""
    return "".join((sku or "").split()).upper()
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


_cm_global_limiter = TokenBucket(rate_per_sec=CM_TENANT_RPM / 60, burst=2)
_cm_sub_limiters:     dict[str, TokenBucket] = {}
_cm_sub_lock          = threading.Lock()
_metric_sub_limiters: dict[str, TokenBucket] = {}
_metric_sub_lock      = threading.Lock()


def _sub_cm_limiter(sub_id: str) -> TokenBucket:
    with _cm_sub_lock:
        if sub_id not in _cm_sub_limiters:
            _cm_sub_limiters[sub_id] = TokenBucket(rate_per_sec=CM_SUB_RPM / 60, burst=1)
        return _cm_sub_limiters[sub_id]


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


def az(args: list[str], subscription_id: str | None = None,
       is_metric: bool = False, is_cm: bool = False) -> Any:
    if is_cm:
        _cm_global_limiter.acquire()
        if subscription_id:
            _sub_cm_limiter(subscription_id).acquire()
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
        if is_cm:
            _cm_global_limiter.acquire()
            if subscription_id:
                _sub_cm_limiter(subscription_id).acquire()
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
        print("       Log in first, then re-run. Isolated client session:")
        print("         AZURE_CONFIG_DIR=~/.eptura az login   →   --config-dir ~/.eptura")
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
    sku = plan.get("sku") or {}
    if is_free_tier(sku) or is_function_plan(plan):
        return False
    return (plan.get("numberOfSites", 0) or 0) >= 1


def os_type(plan: dict) -> str:
    """Windows vs Linux. `reserved=true` is the authoritative Linux marker; kind backs it up."""
    if plan.get("reserved") is True or "linux" in (plan.get("kind") or "").lower():
        return "Linux"
    return "Windows"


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


# ── Cost Management (one grouped call per sub) ────────────────────────────────

def get_sub_cost_map(sub_id: str, cm_start: str, cm_end: str) -> dict[str, tuple[float, str]]:
    """{plan_resource_id_lower: (actual_cost, currency)} for the window — one call."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{cm_start}T00:00:00Z", "to": f"{cm_end}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In",
                "values": ["Microsoft.Web/serverFarms", "microsoft.web/serverfarms"],
            }},
        },
    }
    result = az(
        ["rest", "--method", "POST",
         "--url", (f"https://management.azure.com/subscriptions/{sub_id}"
                   "/providers/Microsoft.CostManagement/query?api-version=2023-11-01"),
         "--body", json.dumps(body)],
        subscription_id=sub_id, is_cm=True,
    )
    out: dict[str, tuple[float, str]] = {}
    if not result:
        return out
    props = result.get("properties", {})
    rows, cols = props.get("rows", []), [c["name"] for c in props.get("columns", [])]
    if not rows or not cols or "ResourceId" not in cols:
        return out
    ci = cols.index("Cost") if "Cost" in cols else 0
    ri = cols.index("ResourceId")
    ui = cols.index("Currency") if "Currency" in cols else None
    for row in rows:
        rid = str(row[ri]).lower()
        if not rid:
            continue
        cost = round(float(row[ci]), 4)
        cur  = str(row[ui]) if ui is not None else "N/A"
        out[rid] = (round(out[rid][0] + cost, 4), cur) if rid in out else (cost, cur)
    return out


# ── Retail Prices API (public, no auth) — per-region price map ────────────────

_price_cache: dict[str, dict[str, float]] = {}
_price_lock = threading.Lock()


def _arm_region(region: str) -> str:
    """Azure display name → ARM region code: 'UK South' -> 'uksouth'."""
    return "".join((region or "").split()).lower()


def fetch_region_prices(region: str) -> dict[str, float]:
    """{normalised_sku: hourly_retail_price} for App Service in a region (cached)."""
    with _price_lock:
        if region in _price_cache:
            return _price_cache[region]

    prices: dict[str, float] = {}
    flt = (f"serviceName eq 'Azure App Service' and armRegionName eq '{_arm_region(region)}' "
           f"and priceType eq 'Consumption'")
    url: str | None = ("https://prices.azure.com/api/retail/prices?"
                       + urllib.parse.urlencode({"$filter": flt, "currencyCode": "USD"}))
    try:
        while url:
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read().decode())
            for item in data.get("Items", []):
                sku   = _norm(item.get("skuName", ""))
                price = item.get("retailPrice")
                if sku and price is not None and price > 0:
                    # keep the lowest meter per SKU (Linux base) for ratio consistency
                    if sku not in prices or price < prices[sku]:
                        prices[sku] = float(price)
            url = data.get("NextPageLink")
    except Exception as exc:  # network/parse — degrade to linear-est fallback later
        LOG.log(f"  WARN: retail price fetch failed for {region}: {str(exc)[:100]}")

    with _price_lock:
        _price_cache[region] = prices
    return prices


# ── Recommendation (pure — no I/O, unit-testable) ─────────────────────────────

def recommend(sku_name: str, cpu_peak: float | None, mem_peak: float | None,
              target: float, ceiling: float, num_sites: int = 1) -> dict:
    """
    Smallest in-family SKU keeping ALL THREE constraints within bounds:
      CPU peak <= target, memory peak <= target, AND the plan's app count fits the
      target SKU's per-instance app-density rating (num_sites <= target max_apps).
    status ∈ RECOMMEND | NO_SAFE_STEP | DENSITY_LIMIT | AT_FLOOR | UNKNOWN_SKU |
             INSUFFICIENT_DATA.
    """
    entry = SKU_CATALOG.get(_norm(sku_name))
    if not entry:
        return {"status": "UNKNOWN_SKU"}
    if cpu_peak is None or mem_peak is None:
        return {"status": "INSUFFICIENT_DATA"}

    smaller = sorted(
        [(n, e) for n, e in SKU_CATALOG.items()
         if e["family"] == entry["family"] and e["rank"] < entry["rank"]],
        key=lambda x: x[1]["rank"],          # ascending: smallest first
    )
    if not smaller:
        return {"status": "AT_FLOOR"}

    density_capped = False                   # a deeper rung fit on metrics but not app density
    for name, e in smaller:                  # smallest SKU satisfying ALL constraints wins
        proj_cpu = cpu_peak * entry["cores"]  / e["cores"]
        proj_mem = mem_peak * entry["ram_gb"] / e["ram_gb"]
        metrics_ok = (proj_cpu <= target and proj_mem <= target
                      and max(proj_cpu, proj_mem) <= ceiling)
        max_apps  = e.get("max_apps")
        density_ok = max_apps is None or num_sites <= max_apps
        if metrics_ok and not density_ok:
            density_capped = True            # this rung would fit but holds too few apps
        if metrics_ok and density_ok:
            return {
                "status":     "RECOMMEND",
                "target_sku":  name,
                "proj_cpu":    round(proj_cpu, 1),
                "proj_mem":    round(proj_mem, 1),
                "binding":     "CPU" if proj_cpu >= proj_mem else "MEM",
                "steps_down":  entry["rank"] - e["rank"],
                "target_cores": e["cores"],
                "cur_cores":   entry["cores"],
                "target_max_apps": max_apps,
                "density_capped":  density_capped,
            }

    # Nothing fit. Diagnose using the one-step-down SKU (the most permissive option):
    # if app density is what blocks it (and metrics would have allowed it), that's a
    # distinct, actionable cause — move apps off before resizing.
    one_name, one = smaller[-1]
    pc = cpu_peak * entry["cores"]  / one["cores"]
    pm = mem_peak * entry["ram_gb"] / one["ram_gb"]
    metrics_block = pc > target or pm > target or max(pc, pm) > ceiling
    one_max = one.get("max_apps")
    if (one_max is not None and num_sites > one_max) and not metrics_block:
        return {"status": "DENSITY_LIMIT", "binding": "APPS",
                "num_sites": num_sites, "one_step_max_apps": one_max,
                "one_step_sku": one_name}
    return {"status": "NO_SAFE_STEP", "binding": "CPU" if pc >= pm else "MEM"}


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
            "os_type":          os_type(plan),
            "sku":              sku_label(sku),
            "sku_name":         sku.get("name") or "",
            "sku_tier":         sku.get("tier") or "Unknown",
            "sku_size":         sku.get("size") or "",
            "capacity":         sku.get("capacity") or 0,
            "num_sites":        plan.get("numberOfSites", 0) or 0,
            "plan_resource_id": plan.get("id") or "",
            "cpu_peak":         None,
            "mem_peak":         None,
        })
    LOG.log(f"[{sub_name}] {len(plans)} plan(s), {len(candidates)} dedicated candidate(s)")
    return {"sub_id": sub_id, "sub_name": sub_name,
            "total_plans": len(plans), "candidates": candidates}


def flag_reason(cpu: float | None, mem: float | None, thr: float) -> str | None:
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


# ── Date window: last full calendar month ─────────────────────────────────────

def last_calendar_month(now: datetime) -> tuple[str, str, str, str, str]:
    """(metric_start, metric_end, cm_start, cm_end, label) for the previous month."""
    first_this = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    start_dt   = (first_this - timedelta(days=1)).replace(day=1)
    last_dt    = first_this - timedelta(days=1)
    return (
        start_dt.strftime("%Y-%m-%dT00:00:00Z"),
        first_this.strftime("%Y-%m-%dT00:00:00Z"),   # metrics: exclusive end
        start_dt.strftime("%Y-%m-%d"),                # CM from
        last_dt.strftime("%Y-%m-%d"),                 # CM to (last day of month)
        start_dt.strftime("%B %Y"),
    )


def current_month_to_date(now: datetime) -> tuple[str, str, str, str, str]:
    """Same tuple for the CURRENT month so far — useful for testing fresh plans.
    NOTE: partial-month data; cost (and thus saving) is incomplete. The RECOMMENDATION
    is still valid because it depends only on the utilisation peak, not on cost."""
    first_this = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return (
        first_this.strftime("%Y-%m-%dT00:00:00Z"),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),           # metrics: up to now
        first_this.strftime("%Y-%m-%d"),              # CM from (1st of month)
        now.strftime("%Y-%m-%d"),                     # CM to (today)
        first_this.strftime("%B %Y") + " (MTD)",
    )


# ── Savings ───────────────────────────────────────────────────────────────────

def compute_saving(c: dict) -> None:
    """Set monthly/annual saving + source on a RECOMMEND candidate, in place."""
    c["monthly_saving"] = None
    c["proj_cost"]      = None
    c["saving_source"]  = ""
    rec = c["rec"]
    cost = c.get("cost", 0.0)
    if rec["status"] != "RECOMMEND" or cost <= 0:
        return

    prices = c.get("region_prices") or {}
    cur_p = prices.get(_norm(c["sku_name"]))
    tgt_p = prices.get(_norm(rec["target_sku"]))
    if cur_p and tgt_p and cur_p > 0:
        ratio, source = tgt_p / cur_p, "retail"
    else:
        # In-family Azure pricing is linear in cores; fall back to the core ratio.
        ratio, source = rec["target_cores"] / rec["cur_cores"], "linear-est"

    c["proj_cost"]      = round(cost * ratio, 2)
    c["monthly_saving"] = round(cost * (1 - ratio), 2)
    c["saving_source"]  = source


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE  = "1F4E79"
_GREEN = "C6EFCE"   # actionable recommendation
_AMBER = "FFE0B2"   # flagged but no safe downsize / advisory
_GREY  = "D9D9D9"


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


def _f(v) -> Any:
    return round(v, 1) if isinstance(v, (int, float)) else (v if v is not None else "n/a")


def build_excel(sub_summaries: list[dict], candidates: list[dict], flagged: list[dict],
                output_path: str, account: dict, thr: float, target: float,
                period_label: str) -> None:
    wb = openpyxl.Workbook()
    recs = [c for c in flagged if c["rec"]["status"] == "RECOMMEND"]
    total_cur  = sum(c.get("cost", 0.0) for c in recs)
    total_save = sum(c["monthly_saving"] for c in recs if c.get("monthly_saving"))
    currency = next((c["currency"] for c in recs if c.get("currency") not in ("N/A", "", None)), "N/A")

    # ── Sheet 1: Summary ──────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    ws.append(["App Service Plan Right-Sizing Report"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID", account.get("tenantId", "")])
    ws.append(["Active account", account.get("name", "")])
    ws.append(["Metric / cost window", period_label])
    ws.append(["Flag threshold", f"peak < {thr:g}%"])
    ws.append(["Downsize target", f"projected peak <= {target:g}%"])
    ws.append([])
    ws.append(["HEADLINE", ""])
    ws.append(["Dedicated plans scanned", len(candidates)])
    ws.append(["Flagged (under-utilised)", len(flagged)])
    ws.append(["Actionable downsize recommendations", len(recs)])
    ws.append([f"Current cost of those plans ({period_label})", round(total_cur, 2), currency])
    ws.append(["Estimated monthly saving", round(total_save, 2), currency])
    ws.append(["Estimated annual saving", round(total_save * 12, 2), currency])
    ws.append([])
    ws.append(["Per-subscription breakdown"])
    head_row = ws.max_row + 1
    ws.append(["Subscription", "Scanned", "Flagged", "Recommendations", "Monthly Saving", "Currency"])
    for c in ws[head_row + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)
    by_sub: dict[str, dict] = defaultdict(lambda: {"scanned": 0, "flagged": 0, "recs": 0, "save": 0.0, "cur": "N/A"})
    for c in candidates:
        by_sub[c["sub_name"]]["scanned"] += 1
    for c in flagged:
        by_sub[c["sub_name"]]["flagged"] += 1
        if c["rec"]["status"] == "RECOMMEND":
            by_sub[c["sub_name"]]["recs"] += 1
            if c.get("monthly_saving"):
                by_sub[c["sub_name"]]["save"] += c["monthly_saving"]
            if c.get("currency") not in ("N/A", "", None):
                by_sub[c["sub_name"]]["cur"] = c["currency"]
    for sub, d in sorted(by_sub.items(), key=lambda x: -x[1]["save"]):
        ws.append([sub, d["scanned"], d["flagged"], d["recs"], round(d["save"], 2), d["cur"]])
    _widths(ws, [46, 12, 10, 18, 16, 10])

    # ── Sheet 2: Recommendations ──────────────────────────────────────────────
    ws2 = wb.create_sheet("Recommendations")
    cols = ["Flag", "Subscription", "Resource Group", "Plan Name", "Location", "OS",
            "Current SKU", "Tier", "Size", "→ Recommend", "Status", "Steps",
            "CPU Peak %", "Mem Peak %", "Proj CPU %", "Proj Mem %", "Binding",
            "Instances", "Apps", "Tgt Max Apps", f"Current Cost ({period_label})", "Proj Cost",
            "Monthly Saving", "Annual Saving", "Saving Source", "Currency", "Plan Resource ID"]
    ws2.append(cols)
    _header(ws2)
    # actionable recommendations first, by saving desc; then the rest
    def sort_key(c):
        is_rec = c["rec"]["status"] == "RECOMMEND"
        return (0 if is_rec else 1, -(c.get("monthly_saving") or 0))
    for c in sorted(flagged, key=sort_key):
        rec = c["rec"]
        is_rec = rec["status"] == "RECOMMEND"
        # app-density ceiling of the recommended SKU (or the SKU that blocked it)
        if is_rec:
            _tm = rec.get("target_max_apps")
            tgt_max = "no cap" if _tm is None else _tm
        elif rec["status"] == "DENSITY_LIMIT":
            tgt_max = rec.get("one_step_max_apps", "—")
        else:
            tgt_max = "—"
        ws2.append([
            c["flag"], c["sub_name"], c["resource_group"], c["plan_name"], c["location"], c["os_type"],
            c["sku_name"] or c["sku"], c["sku_tier"], c["sku_size"],
            rec.get("target_sku", "—"), rec["status"],
            rec.get("steps_down", ""),
            _f(c["cpu_peak"]), _f(c["mem_peak"]),
            _f(rec.get("proj_cpu")), _f(rec.get("proj_mem")), rec.get("binding", ""),
            c["capacity"], c["num_sites"], tgt_max,
            round(c.get("cost", 0.0), 2) if c.get("cost") else "n/a",
            c.get("proj_cost") if c.get("proj_cost") is not None else "n/a",
            c.get("monthly_saving") if c.get("monthly_saving") is not None else "n/a",
            round(c["monthly_saving"] * 12, 2) if c.get("monthly_saving") else "n/a",
            c.get("saving_source", ""), c.get("currency", "N/A"), c["plan_resource_id"],
        ])
        _row_fill(ws2, ws2.max_row, PatternFill("solid", fgColor=_GREEN if is_rec else _AMBER))
    _widths(ws2, [9, 24, 22, 30, 14, 9, 12, 12, 10, 12, 16, 6, 10, 10, 10, 10, 8,
                  9, 6, 12, 18, 12, 14, 14, 12, 9, 80])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    # ── Sheet 3: All Plans Scanned ────────────────────────────────────────────
    ws3 = wb.create_sheet("All Plans Scanned")
    ws3.append(["Flag", "Subscription", "Resource Group", "Plan Name", "Location", "OS",
                "Current SKU", "Tier", "Size", "Instances", "Apps",
                "CPU Peak %", "Mem Peak %", "Plan Resource ID"])
    _header(ws3)
    for c in sorted(candidates, key=lambda x: (x["sub_name"], x["plan_name"])):
        ws3.append([c.get("flag") or "OK", c["sub_name"], c["resource_group"], c["plan_name"],
                    c["location"], c["os_type"], c["sku_name"] or c["sku"], c["sku_tier"], c["sku_size"],
                    c["capacity"], c["num_sites"],
                    _f(c["cpu_peak"]), _f(c["mem_peak"]), c["plan_resource_id"]])
    _widths(ws3, [10, 24, 22, 30, 14, 9, 12, 12, 10, 9, 6, 10, 10, 80])
    ws3.freeze_panes = "A2"
    if ws3.max_row > 1:
        ws3.auto_filter.ref = ws3.dimensions

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Recommend in-family downsizes for over-provisioned App Service Plans.")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD,
                   help=f"Flag if a monthly peak is below this %% (default {DEFAULT_THRESHOLD:g}).")
    p.add_argument("--target", type=float, default=DEFAULT_TARGET,
                   help=f"Aim post-downsize peak at or below this %% (default {DEFAULT_TARGET:g}).")
    p.add_argument("--ceiling", type=float, default=None,
                   help="Hard cap on projected peak (default target+5).")
    p.add_argument("--current-month", action="store_true",
                   help="Use the CURRENT month-to-date instead of last full month. "
                        "Partial data (cost/saving incomplete) — handy for testing fresh plans.")
    p.add_argument("--output", default=None, help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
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
        LOG.log(f"TEST MODE: selected '{counts[0][1]['name']}' ({counts[0][0]} plans)")
        return [counts[0][1]]
    return subs


def main() -> None:
    global _AZURE_CONFIG_DIR
    args = parse_args()
    ceiling = args.ceiling if args.ceiling is not None else args.target + 5.0

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            print(f"ERROR: --config-dir '{args.config_dir}' does not exist.")
            sys.exit(1)
        _AZURE_CONFIG_DIR = cfg
        LOG.log(f"Using client config dir: {cfg}")
    else:
        LOG.log("Using default Azure CLI session (no --config-dir given).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")

    window_fn = current_month_to_date if args.current_month else last_calendar_month
    m_start, m_end, cm_start, cm_end, period_label = window_fn(datetime.now(timezone.utc))
    LOG.log(f"Window: {period_label}  (metrics {m_start}→{m_end}, cost {cm_start}→{cm_end})")
    LOG.log(f"Flag < {args.threshold:g}%  |  downsize target <= {args.target:g}%  (ceiling {ceiling:g}%)")

    subs = get_subscriptions()
    if not subs:
        print("No enabled subscriptions found.")
        sys.exit(1)
    LOG.log(f"Found {len(subs)} enabled subscription(s).")
    subs = select_subscriptions(args, subs)
    single = args.test or args.sub is not None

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

    # ── Phase 2: metrics ─────────────────────────────────────────────────────
    if candidates:
        LOG.log(f"\n=== Phase 2: Metrics — {len(candidates)} plan(s) ({MAX_METRIC_WORKERS} parallel) ===")
        done = [0]; dlock = threading.Lock()

        def fetch(c: dict) -> None:
            peaks = get_plan_peaks(c["plan_resource_id"], c["sub_id"], m_start, m_end)
            c["cpu_peak"] = peaks["CpuPercentage"]
            c["mem_peak"] = peaks["MemoryPercentage"]
            with dlock:
                done[0] += 1
                if done[0] % 50 == 0 or done[0] == len(candidates):
                    LOG.log(f"  measured {done[0]}/{len(candidates)}")

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            futs = {ex.submit(fetch, c): c for c in candidates}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR metrics {futs[fut]['plan_name']}: {exc}")
        LOG.log("Phase 2 done.")

    # ── Flag + recommend (pure) ──────────────────────────────────────────────
    for c in candidates:
        c["flag"] = flag_reason(c["cpu_peak"], c["mem_peak"], args.threshold)
    flagged = [c for c in candidates if c["flag"] and c["flag"] != "NO_DATA"]
    for c in flagged:
        c["rec"] = recommend(c["sku_name"], c["cpu_peak"], c["mem_peak"],
                             args.target, ceiling, c["num_sites"])
    recs = [c for c in flagged if c["rec"]["status"] == "RECOMMEND"]
    LOG.log(f"\nFlagged: {len(flagged)}  |  actionable recommendations: {len(recs)}")

    # ── Phase 3: cost (only subs that have recommendations) ──────────────────
    rec_subs = sorted({c["sub_id"] for c in recs})
    if rec_subs:
        LOG.log(f"\n=== Phase 3: Cost — 1 grouped call × {len(rec_subs)} sub(s) ===")
        cost_maps: dict[str, dict] = {}
        clock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_cost_map(sid, cm_start, cm_end)
            with clock:
                cost_maps[sid] = cmap

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs = {ex.submit(fetch_cost, sid): sid for sid in rec_subs}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {futs[fut][:8]}: {exc}")
        for c in recs:
            cost, cur = cost_maps.get(c["sub_id"], {}).get(c["plan_resource_id"].lower(), (0.0, "N/A"))
            c["cost"], c["currency"] = cost, cur
        LOG.log("Phase 3 done.")

    # ── Phase 4: retail prices (only regions with recommendations) ───────────
    rec_regions = sorted({c["location"] for c in recs if c["location"]})
    if rec_regions:
        LOG.log(f"\n=== Phase 4: Retail prices — {len(rec_regions)} region(s) ===")
        for region in rec_regions:
            pm = fetch_region_prices(region)
            LOG.log(f"  [{region}] {len(pm)} SKU price(s)")
        for c in recs:
            c["region_prices"] = _price_cache.get(c["location"], {})

    # ── Savings ──────────────────────────────────────────────────────────────
    for c in recs:
        compute_saving(c)

    total_save = sum(c["monthly_saving"] for c in recs if c.get("monthly_saving"))
    currency = next((c.get("currency") for c in recs if c.get("currency") not in ("N/A", "", None)), "N/A")

    # ── Output ───────────────────────────────────────────────────────────────
    tenant = (account.get("tenantId") or "tenant")[:8]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag = "TEST_" if single else ""
    client = (os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") or tenant) if _AZURE_CONFIG_DIR else tenant
    out = args.output or f"rightsizing_{tag}{client}_{ts}.xlsx"
    build_excel(sub_summaries, candidates, flagged, out, account, args.threshold, args.target, period_label)

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Plans scanned : {len(candidates)}  |  flagged : {len(flagged)}  |  recommendations : {len(recs)}")
    LOG.log(f"Estimated monthly saving : {total_save:.2f} {currency}")
    LOG.log(f"Estimated annual  saving : {total_save * 12:.2f} {currency}")

    top = sorted(recs, key=lambda x: -(x.get("monthly_saving") or 0))[:25]
    if top:
        LOG.log("")
        LOG.log(f"{'Plan':<30} {'Cur':>6} {'→':>3} {'New':>6} {'pCPU':>5} {'pMem':>5} "
                f"{'Save/mo':>9} {'Src':>11}")
        LOG.log("-" * 92)
        for c in top:
            r = c["rec"]
            LOG.log(f"{c['plan_name']:<30} {c['sku_name']:>6} {'→':>3} {r['target_sku']:>6} "
                    f"{_f(r['proj_cpu']):>5} {_f(r['proj_mem']):>5} "
                    f"{(c.get('monthly_saving') or 0):>9.2f} {c.get('saving_source',''):>11}")


if __name__ == "__main__":
    main()
