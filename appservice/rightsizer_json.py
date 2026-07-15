#!/usr/bin/env python3
"""
rightsizer_json.py

JSON variant of rightsizer.py. Recommends in-family DOWNSIZES for over-provisioned
App Service Plans and emits a single recommendation CATEGORY in the shared FinOps
JSON shape — one recommendation per resource.

This is the JSON copy described in APPSERVICE_JSON_WRAPPER_REQUIREMENTS.md. The
original rightsizer.py (Excel output) is untouched. This copy:
  * produces JSON only (no Excel),
  * uses a rolling LAST-30-DAYS metric + cost window from the run date (via --days),
  * emits ONLY actionable rows where rec.status == "RECOMMEND",
  * supports --category-json-output for the wrapper,
  * tracks per-subscription failures in the category metadata (use --strict to abort).

CATEGORY
--------
  factorKey = "overprovisioned_appservice_compute"

MODEL (unchanged from rightsizer.py)
------------------------------------
  projected_peak% = current_peak% x (current_capacity / target_capacity), applied
  separately to CPU (cores) and memory (RAM GB). Smallest in-family SKU where both
  projected peaks stay <= target, app-density permitting, wins. Saving is the actual
  billed cost x (target_price / current_price), priced from the Retail Prices API.

USAGE
-----
  python3 rightsizer_json.py                       # full tenant -> envelope JSON
  python3 rightsizer_json.py --test                # single (richest) subscription
  python3 rightsizer_json.py --sub "Prod" --threshold 30 --target 60
  python3 rightsizer_json.py --category-json-output r.json   # category object only (wrapper)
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

# ── Category identity ─────────────────────────────────────────────────────────
FACTOR_KEY = "overprovisioned_appservice_compute"
SCRIPT_NAME = "rightsizer_json.py"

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
MONTH_DAYS        = 30.0   # normalise a --days window cost to a 30-day monthly run-rate

# ── SKU catalog (cores/RAM/app-density per instance) ──────────────────────────
SKU_CATALOG: dict[str, dict] = {
    "B1":   {"family": "B",    "rank": 0, "cores": 1,  "ram_gb": 1.75, "max_apps": 8},
    "B2":   {"family": "B",    "rank": 1, "cores": 2,  "ram_gb": 3.5,  "max_apps": 16},
    "B3":   {"family": "B",    "rank": 2, "cores": 4,  "ram_gb": 7,    "max_apps": 32},
    "S1":   {"family": "S",    "rank": 0, "cores": 1,  "ram_gb": 1.75, "max_apps": 8},
    "S2":   {"family": "S",    "rank": 1, "cores": 2,  "ram_gb": 3.5,  "max_apps": 16},
    "S3":   {"family": "S",    "rank": 2, "cores": 4,  "ram_gb": 7,    "max_apps": 32},
    "P1V2": {"family": "Pv2",  "rank": 0, "cores": 1,  "ram_gb": 3.5,  "max_apps": 8},
    "P2V2": {"family": "Pv2",  "rank": 1, "cores": 2,  "ram_gb": 7,    "max_apps": 16},
    "P3V2": {"family": "Pv2",  "rank": 2, "cores": 4,  "ram_gb": 14,   "max_apps": 32},
    "P0V3": {"family": "Pv3",  "rank": 0, "cores": 1,  "ram_gb": 4,    "max_apps": 8},
    "P1V3": {"family": "Pv3",  "rank": 1, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "P2V3": {"family": "Pv3",  "rank": 2, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "P3V3": {"family": "Pv3",  "rank": 3, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    "P1MV3": {"family": "Pmv3", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": 32},
    "P2MV3": {"family": "Pmv3", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": 64},
    "P3MV3": {"family": "Pmv3", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "P4MV3": {"family": "Pmv3", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "P5MV3": {"family": "Pmv3", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
    "P0V4": {"family": "Pv4",  "rank": 0, "cores": 1,  "ram_gb": 4,    "max_apps": 8},
    "P1V4": {"family": "Pv4",  "rank": 1, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "P2V4": {"family": "Pv4",  "rank": 2, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "P3V4": {"family": "Pv4",  "rank": 3, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    "P1MV4": {"family": "Pmv4", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": 32},
    "P2MV4": {"family": "Pmv4", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": None},
    "P3MV4": {"family": "Pmv4", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "P4MV4": {"family": "Pmv4", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "P5MV4": {"family": "Pmv4", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
    "I1V2": {"family": "Iv2",  "rank": 0, "cores": 2,  "ram_gb": 8,    "max_apps": 16},
    "I2V2": {"family": "Iv2",  "rank": 1, "cores": 4,  "ram_gb": 16,   "max_apps": 32},
    "I3V2": {"family": "Iv2",  "rank": 2, "cores": 8,  "ram_gb": 32,   "max_apps": 64},
    "I4V2": {"family": "Iv2",  "rank": 3, "cores": 16, "ram_gb": 64,   "max_apps": None},
    "I5V2": {"family": "Iv2",  "rank": 4, "cores": 32, "ram_gb": 128,  "max_apps": None},
    "I6V2": {"family": "Iv2",  "rank": 5, "cores": 64, "ram_gb": 256,  "max_apps": None},
    "I1V4": {"family": "Iv4",  "rank": 0, "cores": 2,  "ram_gb": 8,    "max_apps": None},
    "I2V4": {"family": "Iv4",  "rank": 1, "cores": 4,  "ram_gb": 16,   "max_apps": None},
    "I3V4": {"family": "Iv4",  "rank": 2, "cores": 8,  "ram_gb": 32,   "max_apps": None},
    "I4V4": {"family": "Iv4",  "rank": 3, "cores": 16, "ram_gb": 64,   "max_apps": None},
    "I5V4": {"family": "Iv4",  "rank": 4, "cores": 32, "ram_gb": 128,  "max_apps": None},
    "I6V4": {"family": "Iv4",  "rank": 5, "cores": 64, "ram_gb": 256,  "max_apps": None},
    "I1MV4": {"family": "Imv4", "rank": 0, "cores": 2,  "ram_gb": 16,  "max_apps": None},
    "I2MV4": {"family": "Imv4", "rank": 1, "cores": 4,  "ram_gb": 32,  "max_apps": None},
    "I3MV4": {"family": "Imv4", "rank": 2, "cores": 8,  "ram_gb": 64,  "max_apps": None},
    "I4MV4": {"family": "Imv4", "rank": 3, "cores": 16, "ram_gb": 128, "max_apps": None},
    "I5MV4": {"family": "Imv4", "rank": 4, "cores": 32, "ram_gb": 256, "max_apps": None},
}


def _norm(sku: str) -> str:
    """Normalise a SKU name so 'P2 v3', 'p2v3', 'P2V3' all collapse to 'P2V3'."""
    return "".join((sku or "").split()).upper()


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
            print(f"[{elapsed:7.1f}s] {msg}", flush=True, file=sys.stderr)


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
        # Trust only an EXPLICIT retry-after hint — never the literal status code "429"
        # (or any stray number in the message), which could produce a ~429s backoff.
        for kw in ("retry-after", "retry after", "retryafter", "retry in", "try again in"):
            idx = combined.find(kw)
            if idx == -1:
                continue
            window = combined[idx + len(kw): idx + len(kw) + 24]
            num, started = "", False              # first number after the hint, junk-tolerant
            for ch in window:
                if ch.isdigit() or (ch == "." and started):
                    num, started = num + ch, True
                elif started:
                    break
            if num:
                try:
                    val = float(num)
                except ValueError:
                    val = 0.0
                if 1 <= val <= 600:
                    return True, val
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
        print(f"ERROR: no active Azure session {where}.", file=sys.stderr)
        print("       Log in first, then re-run. Isolated client session:", file=sys.stderr)
        print("         AZURE_CONFIG_DIR=~/.eptura az login   ->   --config-dir ~/.eptura", file=sys.stderr)
        if stderr:
            print(f"       ({stderr[:160]})", file=sys.stderr)
        sys.exit(1)
    return account


# Subscription states that still run/bill resources ("Disabled" stops new billing).
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}


def get_subscriptions(include_disabled: bool = False) -> list[dict]:
    result = az(["account", "list", "--all"]) or []
    if include_disabled:
        return result
    return [s for s in result if s.get("state") in ACTIVE_SUB_STATES]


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
                    if sku not in prices or price < prices[sku]:
                        prices[sku] = float(price)
            url = data.get("NextPageLink")
    except Exception as exc:
        LOG.log(f"  WARN: retail price fetch failed for {region}: {str(exc)[:100]}")

    with _price_lock:
        _price_cache[region] = prices
    return prices


# ── Recommendation (pure — no I/O) ────────────────────────────────────────────

def recommend(sku_name: str, cpu_peak: float | None, mem_peak: float | None,
              target: float, ceiling: float, num_sites: int = 1) -> dict:
    """Smallest in-family SKU keeping CPU/mem projected peaks <= target and app density OK.
    status in RECOMMEND | NO_SAFE_STEP | DENSITY_LIMIT | AT_FLOOR | UNKNOWN_SKU | INSUFFICIENT_DATA."""
    entry = SKU_CATALOG.get(_norm(sku_name))
    if not entry:
        return {"status": "UNKNOWN_SKU"}
    if cpu_peak is None or mem_peak is None:
        return {"status": "INSUFFICIENT_DATA"}

    smaller = sorted(
        [(n, e) for n, e in SKU_CATALOG.items()
         if e["family"] == entry["family"] and e["rank"] < entry["rank"]],
        key=lambda x: x[1]["rank"],
    )
    if not smaller:
        return {"status": "AT_FLOOR"}

    density_capped = False
    for name, e in smaller:
        proj_cpu = cpu_peak * entry["cores"]  / e["cores"]
        proj_mem = mem_peak * entry["ram_gb"] / e["ram_gb"]
        metrics_ok = (proj_cpu <= target and proj_mem <= target
                      and max(proj_cpu, proj_mem) <= ceiling)
        max_apps  = e.get("max_apps")
        density_ok = max_apps is None or num_sites <= max_apps
        if metrics_ok and not density_ok:
            density_capped = True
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


# ── Window: rolling last N days ───────────────────────────────────────────────

def last_n_days(now: datetime, days: int) -> tuple[str, str, str, str, str]:
    """(metric_start, metric_end, cm_start, cm_end, label) for a rolling window."""
    start = now - timedelta(days=days)
    return (
        start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        start.strftime("%Y-%m-%d"),
        now.strftime("%Y-%m-%d"),
        f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})",
    )


# ── Savings ───────────────────────────────────────────────────────────────────

def compute_saving(c: dict, days: int) -> None:
    """Set monthly cost/saving + source on a RECOMMEND candidate, in place.
    Cost Management returns the ACTUAL total over the whole --days window; normalise it
    to a 30-day monthly run-rate so 'monthly'/'annual' figures are correct for ANY --days.
    At the default --days 30 the factor is 1.0, so nothing changes."""
    factor = MONTH_DAYS / days if days > 0 else 1.0
    c["window_cost"]    = round(c.get("cost", 0.0), 2)          # raw actual over the window
    c["monthly_cost"]   = round(c.get("cost", 0.0) * factor, 2) # 30-day run-rate
    c["monthly_saving"] = None
    c["proj_cost"]      = None
    c["saving_source"]  = ""
    rec = c["rec"]
    monthly_cost = c["monthly_cost"]
    if rec["status"] != "RECOMMEND" or monthly_cost <= 0:
        return

    prices = c.get("region_prices") or {}
    cur_p = prices.get(_norm(c["sku_name"]))
    tgt_p = prices.get(_norm(rec["target_sku"]))
    if cur_p and tgt_p and cur_p > 0:
        ratio, source = tgt_p / cur_p, "retail"
    else:
        ratio, source = rec["target_cores"] / rec["cur_cores"], "linear-est"

    c["proj_cost"]      = round(monthly_cost * ratio, 2)
    c["monthly_saving"] = round(monthly_cost * (1 - ratio), 2)
    c["saving_source"]  = source


# ── Recommendation mapping ────────────────────────────────────────────────────

def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def to_recommendation(c: dict, threshold: float, target: float, ceiling: float,
                      period_label: str) -> dict:
    """Map one RECOMMEND candidate to the shared recommendation shape."""
    rec = c["rec"]
    cur = _currency(c)
    saving = c.get("monthly_saving")
    cur_sku = c["sku_name"] or c["sku"]

    description = (f"Downsize App Service Plan '{c['plan_name']}' from {cur_sku} to "
                   f"{rec['target_sku']} — over the last window it peaked at "
                   f"{_round1(c['cpu_peak'])}% CPU / {_round1(c['mem_peak'])}% memory "
                   f"(projected {rec.get('proj_cpu')}% / {rec.get('proj_mem')}% after downsize).")
    if saving is not None and saving > 0:
        description += f" Estimated saving ~{saving:.2f} {cur}/month."

    return {
        "subscriptionId":   c["sub_id"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["plan_resource_id"],
        "resourceName":     c["plan_name"],
        "region":           _arm_region(c["location"]),
        "action":           "downsize_app_service_plan",
        "currentConfig": {
            "sku":               c["sku_name"],
            "skuTier":           c["sku_tier"],
            "skuSize":           c["sku_size"],
            "osType":            c["os_type"],
            "instances":         c["capacity"],
            "appCount":          c["num_sites"],
            "cpuPeakPercent":    _round1(c["cpu_peak"]),
            "memoryPeakPercent": _round1(c["mem_peak"]),
        },
        # recommendedConfig mirrors currentConfig's keys exactly (post-downsize state).
        # Directives (action/requiresReview) and non-state extras live in metadata.
        "recommendedConfig": {
            "sku":               rec["target_sku"],
            "skuTier":           c["sku_tier"],
            "skuSize":           rec["target_sku"],
            "osType":            c["os_type"],
            "instances":         c["capacity"],
            "appCount":          c["num_sites"],
            "cpuPeakPercent":    rec.get("proj_cpu"),
            "memoryPeakPercent": rec.get("proj_mem"),
        },
        "potentialSavings": saving,
        "currency":         cur,
        "description":      description,
        "metadata": {
            "script":               SCRIPT_NAME,
            "requiresReview":       True,
            "stepsDown":            rec.get("steps_down"),
            "bindingMetric":        rec.get("binding"),
            "targetMaxApps":        rec.get("target_max_apps"),
            "flag":                 c.get("flag"),
            "recommendationStatus": rec["status"],
            "thresholdPercent":     threshold,
            "targetPercent":        target,
            "ceilingPercent":       ceiling,
            "currentCost":          c.get("monthly_cost", round(c.get("cost", 0.0), 2)),
            "windowCost":           c.get("window_cost", round(c.get("cost", 0.0), 2)),
            "projectedCost":        c.get("proj_cost"),
            "annualSavings":        round(saving * 12, 2) if saving is not None else None,
            "savingSource":         c.get("saving_source"),
            "densityCapped":        rec.get("density_capped"),
            "resourceGroup":        c["resource_group"],
            "costWindow":           period_label,
        },
    }


def _round1(v: Any) -> Any:
    return round(v, 1) if isinstance(v, (int, float)) else v


# ── Analysis ───────────────────────────────────────────────────────────────────

def analyze(subs: list[dict], days: int, threshold: float, target: float,
            ceiling: float, strict: bool) -> tuple[list[dict], dict]:
    now = datetime.now(timezone.utc)
    m_start, m_end, cm_start, cm_end, period_label = last_n_days(now, days)
    LOG.log(f"Window: {period_label}  (metrics {m_start}->{m_end})")
    LOG.log(f"Flag < {threshold:g}%  |  target <= {target:g}%  (ceiling {ceiling:g}%)")

    failed: list[dict] = []

    # ── Phase 1: discovery ───────────────────────────────────────────────────
    LOG.log(f"=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s): s for s in subs}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                res = fut.result()
                sub_summaries.append(res)
                candidates.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{s['name']}]: {exc}")
                failed.append({"subscriptionId": s["id"], "subscriptionName": s["name"],
                               "phase": "discovery", "error": str(exc)[:200]})
                if strict:
                    raise
    LOG.log(f"Phase 1 done — {len(candidates)} dedicated plan(s) to measure.")

    # ── Phase 2: metrics ─────────────────────────────────────────────────────
    if candidates:
        LOG.log(f"=== Phase 2: Metrics — {len(candidates)} plan(s) ===")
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
            futs2 = {ex.submit(fetch, c): c for c in candidates}
            for fut in as_completed(futs2):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR metrics {futs2[fut]['plan_name']}: {exc}")

    # ── Flag + recommend (pure) ──────────────────────────────────────────────
    for c in candidates:
        c["flag"] = flag_reason(c["cpu_peak"], c["mem_peak"], threshold)
    flagged = [c for c in candidates if c["flag"] and c["flag"] != "NO_DATA"]
    for c in flagged:
        c["rec"] = recommend(c["sku_name"], c["cpu_peak"], c["mem_peak"],
                             target, ceiling, c["num_sites"])
    recs = [c for c in flagged if c["rec"]["status"] == "RECOMMEND"]
    LOG.log(f"Flagged: {len(flagged)}  |  actionable recommendations: {len(recs)}")

    # ── Phase 3: cost (only subs that have recommendations) ──────────────────
    rec_subs = sorted({c["sub_id"] for c in recs})
    if rec_subs:
        LOG.log(f"=== Phase 3: Cost — {len(rec_subs)} sub(s) ===")
        cost_maps: dict[str, dict] = {}
        clock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_cost_map(sid, cm_start, cm_end)
            with clock:
                cost_maps[sid] = cmap

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs3 = {ex.submit(fetch_cost, sid): sid for sid in rec_subs}
            for fut in as_completed(futs3):
                sid = futs3[fut]
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {sid[:8]}: {exc}")
                    failed.append({"subscriptionId": sid, "phase": "cost", "error": str(exc)[:200]})
                    if strict:
                        raise
        for c in recs:
            cost, cur = cost_maps.get(c["sub_id"], {}).get(c["plan_resource_id"].lower(), (0.0, "N/A"))
            c["cost"], c["currency"] = cost, cur

    # ── Phase 4: retail prices (only regions with recommendations) ───────────
    rec_regions = sorted({c["location"] for c in recs if c["location"]})
    if rec_regions:
        LOG.log(f"=== Phase 4: Retail prices — {len(rec_regions)} region(s) ===")
        for region in rec_regions:
            pm = fetch_region_prices(region)
            LOG.log(f"  [{region}] {len(pm)} SKU price(s)")
        for c in recs:
            c["region_prices"] = _price_cache.get(c["location"], {})

    # ── Savings ──────────────────────────────────────────────────────────────
    for c in recs:
        compute_saving(c, days)

    recommendations = [to_recommendation(c, threshold, target, ceiling, period_label) for c in recs]
    recommendations.sort(key=lambda r: -((r["potentialSavings"] or 0.0)))
    total_save = sum(r["potentialSavings"] for r in recommendations if r["potentialSavings"])
    currency = next((r["currency"] for r in recommendations if r["currency"] not in ("N/A", "")), "USD")

    metadata = {
        "script":               SCRIPT_NAME,
        "window":               period_label,
        "windowDays":           days,
        "thresholdPercent":     threshold,
        "targetPercent":        target,
        "ceilingPercent":       ceiling,
        "subscriptionsScanned": len(sub_summaries),
        "plansScanned":         len(candidates),
        "plansFlagged":         len(flagged),
        "recommendations":      len(recommendations),
        "estimatedMonthlySaving": round(total_save, 2),
        "currency":             currency,
        "strict":               strict,
        "failedSubscriptions":  failed,
    }
    LOG.log(f"Rightsizer: {len(recommendations)} recommendation(s), ~{total_save:.2f} {currency}/mo")
    return recommendations, metadata


# ── JSON envelope helpers ─────────────────────────────────────────────────────

def build_category(recommendations: list[dict], metadata: dict) -> dict:
    return {"factorKey": FACTOR_KEY, "recommendations": recommendations, "metadata": metadata}


def build_envelope(category: dict, run_id: str | None, mav_name: str, mav_id: str) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "runId":       run_id or now.strftime("%Y-%m-%d"),
        "mavName":     mav_name,
        "mavId":       mav_id,
        "generatedAt": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "categories":  [category],
    }


def write_json(obj: Any, path: str) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Emit over-provisioned (downsize) App Service Plan recommendations as JSON.")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD,
                   help=f"Flag if a peak is below this %% (default {DEFAULT_THRESHOLD:g}).")
    p.add_argument("--target", type=float, default=DEFAULT_TARGET,
                   help=f"Aim post-downsize peak at or below this %% (default {DEFAULT_TARGET:g}).")
    p.add_argument("--ceiling", type=float, default=None,
                   help="Hard cap on projected peak (default target+5).")
    p.add_argument("--days", type=int, default=30, help="Metric/cost window in days (default 30).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--output", default=None,
                   help="Full envelope JSON path (single category). Auto-named if omitted "
                        "and --category-json-output is not given.")
    p.add_argument("--category-json-output", default=None, metavar="PATH",
                   help="Write ONLY the category object to PATH (used by the wrapper).")
    p.add_argument("--strict", action="store_true",
                   help="Abort (non-zero exit) if any subscription fails. Default: log in metadata.")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    return p.parse_args()


def load_subs_file(path: str) -> set[str]:
    """Read a --subs-file: one subscription ID per line; blank lines and #-comments
    (whole-line or trailing) ignored. Returns a set of lowercased subscription IDs."""
    wanted: set[str] = set()
    with open(os.path.expanduser(path), "r", encoding="utf-8") as f:
        for line in f:
            tok = line.split("#", 1)[0].strip()
            if tok:
                wanted.add(tok.lower())
    return wanted


def select_subscriptions(args, subs: list[dict]) -> list[dict]:
    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        picked = [s for s in subs if s["id"].lower() in wanted]
        for missing in sorted(wanted - {s["id"].lower() for s in subs}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        if not picked:
            print("ERROR: none of the requested subscriptions were found.", file=sys.stderr)
            sys.exit(1)
        LOG.log(f"Restricting to {len(picked)} requested subscription(s) from {args.subs_file}.")
        return picked
    if args.sub:
        match = [s for s in subs if args.sub.lower() in (s["name"].lower(), s["id"].lower())]
        if not match:
            match = [s for s in subs if args.sub.lower() in s["name"].lower()]
        if not match:
            print(f"ERROR: no subscription matched '{args.sub}'.", file=sys.stderr)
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
            print(f"ERROR: --config-dir '{args.config_dir}' does not exist.", file=sys.stderr)
            sys.exit(1)
        _AZURE_CONFIG_DIR = cfg
        LOG.log(f"Using client config dir: {cfg}")
    else:
        LOG.log("Using default Azure CLI session (no --config-dir given).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    if not subs:
        print("ERROR: no subscriptions found.", file=sys.stderr)
        sys.exit(1)
    LOG.log(f"Found {len(subs)} subscription(s).")
    subs = select_subscriptions(args, subs)

    recommendations, metadata = analyze(subs, args.days, args.threshold, args.target, ceiling, args.strict)
    category = build_category(recommendations, metadata)

    if args.category_json_output:
        write_json(category, args.category_json_output)
        LOG.log(f"Category JSON written -> {args.category_json_output}")
        return

    envelope = build_envelope(category, args.run_id, args.mav_name, args.mav_id)
    out = args.output
    if not out:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        tenant = (account.get("tenantId") or "tenant")[:8]
        client = (os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") or tenant) \
            if _AZURE_CONFIG_DIR else tenant
        out = f"rightsizing_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
