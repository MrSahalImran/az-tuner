#!/usr/bin/env python3
"""
modernization_json.py

JSON variant of modernization.py. Recommends migrating LEGACY App Service Plans
(Standard, Premium v2) to the core-equivalent PREMIUM v3 SKU, and emits a single
recommendation CATEGORY in the shared FinOps JSON shape — one recommendation per
resource.

This is the JSON copy described in APPSERVICE_JSON_WRAPPER_REQUIREMENTS.md. The
original modernization.py (Excel output) is untouched. This copy:
  * produces JSON only (no Excel),
  * focuses on the STABLE Premium v3 path only — Premium v4 is intentionally NOT
    emitted (it is an advanced/advisory path),
  * uses a rolling LAST-30-DAYS metric + cost window from the run date (via --days),
  * by default emits only positive-saving rows (pv3_saving_mo > 0); pass
    --include-hardware-refresh to also emit hardware-refresh / unpriced legacy rows,
  * supports --category-json-output for the wrapper,
  * tracks per-subscription failures in the category metadata (use --strict to abort).

CATEGORY
--------
  factorKey = "modernisation_appservice_compute"

CORE-EQUIVALENT MAP:  S1/P1V2 -> P0V3 · S2/P2V2 -> P1V3 · S3/P3V2 -> P2V3
Savings use the client's OWN effective rates (on-demand cost / usage from Cost
Management) applied to the target SKU's list retail — generic across MCA/CSP/EA/PAYG.

USAGE
-----
  python3 modernization_json.py                    # full tenant -> envelope JSON
  python3 modernization_json.py --test             # single richest subscription
  python3 modernization_json.py --include-hardware-refresh
  python3 modernization_json.py --category-json-output m.json   # category object only (wrapper)
"""

import argparse
import json
import random
import statistics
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
FACTOR_KEY = "modernisation_appservice_compute"
SCRIPT_NAME = "modernization_json.py"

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
INTERVAL         = "PT1H"

# Azure-standard hours/month for PAYG monthly projection (8760 / 12 = 730).
HOURS_PER_MONTH = 730

# ── SKU -> family ─────────────────────────────────────────────────────────────
SKU_FAMILY: dict[str, str] = {
    "B1": "B",   "B2": "B",   "B3": "B",
    "S1": "S",   "S2": "S",   "S3": "S",
    "P1V2": "Pv2", "P2V2": "Pv2", "P3V2": "Pv2",
    "P0V3": "Pv3", "P1V3": "Pv3", "P2V3": "Pv3", "P3V3": "Pv3",
    "P1MV3": "Pmv3", "P2MV3": "Pmv3", "P3MV3": "Pmv3", "P4MV3": "Pmv3", "P5MV3": "Pmv3",
    "P0V4": "Pv4", "P1V4": "Pv4", "P2V4": "Pv4", "P3V4": "Pv4",
    "P1MV4": "Pmv4", "P2MV4": "Pmv4", "P3MV4": "Pmv4", "P4MV4": "Pmv4", "P5MV4": "Pmv4",
    "I1V2": "Iv2", "I2V2": "Iv2", "I3V2": "Iv2", "I4V2": "Iv2", "I5V2": "Iv2", "I6V2": "Iv2",
    "I1V4": "Iv4", "I2V4": "Iv4", "I3V4": "Iv4", "I4V4": "Iv4", "I5V4": "Iv4", "I6V4": "Iv4",
    "I1MV4": "Imv4", "I2MV4": "Imv4", "I3MV4": "Imv4", "I4MV4": "Imv4", "I5MV4": "Imv4",
}

# Families with a clean dedicated-tier modernisation path (Isolated/ASE out of scope).
LEGACY_FAMILIES: frozenset[str] = frozenset({"S", "Pv2"})

# Core-equivalent target per legacy SKU (same vCPU count). Pv4 kept for internal
# pricing parity only; it is never emitted in JSON.
MODERNIZATION_MAP: dict[str, dict[str, str]] = {
    "S1":   {"pv3": "P0V3", "pv4": "P0V4"},
    "S2":   {"pv3": "P1V3", "pv4": "P1V4"},
    "S3":   {"pv3": "P2V3", "pv4": "P2V4"},
    "P1V2": {"pv3": "P0V3", "pv4": "P0V4"},
    "P2V2": {"pv3": "P1V3", "pv4": "P1V4"},
    "P3V2": {"pv3": "P2V3", "pv4": "P2V4"},
}

# Fixed Azure-published hardware specs (vCPU, GB RAM) for projected memory.
SKU_SPEC: dict[str, tuple[int, float]] = {
    "S1": (1, 1.75), "S2": (2, 3.5), "S3": (4, 7),
    "P1V2": (1, 3.5), "P2V2": (2, 7), "P3V2": (4, 14),
    "P0V3": (1, 4), "P1V3": (2, 8), "P2V3": (4, 16), "P3V3": (8, 32),
    "P0V4": (1, 4), "P1V4": (2, 8), "P2V4": (4, 16), "P3V4": (8, 32),
}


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


_cm_global_limiter    = TokenBucket(rate_per_sec=CM_TENANT_RPM / 60, burst=2)
_cm_sub_limiters:      dict[str, TokenBucket] = {}
_cm_sub_lock           = threading.Lock()
_metric_sub_limiters:  dict[str, TokenBucket] = {}
_metric_sub_lock       = threading.Lock()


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


# ── SKU / plan helpers ────────────────────────────────────────────────────────

def _norm(sku: str) -> str:
    return "".join((sku or "").split()).upper()


def _arm_region(region: str) -> str:
    return "".join((region or "").split()).lower()


_METER_DROP = {"app", "plan", "linux", "windows", "instance", "hour", "hours"}


def _meter_sku(meter: str) -> str:
    """Cost-Management meter name -> normalised SKU: 'P3 v3 App' -> 'P3V3'."""
    if not meter:
        return ""
    toks = [t for t in meter.replace("-", " ").split() if t.lower() not in _METER_DROP]
    return _norm("".join(toks))


def sku_label(sku: dict) -> str:
    tier = sku.get("tier") or sku.get("name") or "Unknown"
    size = sku.get("size") or sku.get("name") or ""
    return f"{tier} ({size})" if size and size not in tier else tier


def is_free_tier(sku: dict) -> bool:
    tier = (sku.get("tier") or "").lower()
    name = (sku.get("name") or "").lower()
    return any(tok in tier for tok in FREE_TIER_TOKENS) or name in FREE_SKU_NAMES


def is_function_plan(plan: dict) -> bool:
    kind = (plan.get("kind") or "").lower()
    tier = ((plan.get("sku") or {}).get("tier") or "").lower()
    return "functionapp" in kind or "elastic" in kind or tier in ("dynamic", "elasticpremium")


def is_dedicated_plan(plan: dict) -> bool:
    return not is_free_tier(plan.get("sku") or {}) and not is_function_plan(plan)


def os_type(plan: dict) -> str:
    if plan.get("reserved") is True or "linux" in (plan.get("kind") or "").lower():
        return "Linux"
    return "Windows"


def is_windows_container(plan: dict) -> bool:
    return bool(plan.get("hyperV", False))


def zone_redundant_flag(plan: dict) -> bool | None:
    zr = plan.get("zoneRedundant")
    if zr is not None:
        return bool(zr)
    zr = (plan.get("properties") or {}).get("zoneRedundant")
    if zr is not None:
        return bool(zr)
    return None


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


# ── Phase 1: Discovery ────────────────────────────────────────────────────────

def discover_subscription(sub: dict) -> dict:
    sub_id, sub_name = sub["id"], sub["name"]
    LOG.log(f"[{sub_name}] listing plans …")
    plans = list_plans(sub_id)
    candidates: list[dict] = []
    for plan in plans:
        if not is_dedicated_plan(plan):
            continue
        sku      = plan.get("sku") or {}
        sku_name = _norm(sku.get("name") or "")
        candidates.append({
            "sub_id":           sub_id,
            "sub_name":         sub_name,
            "resource_group":   plan.get("resourceGroup") or "",
            "plan_name":        plan.get("name") or "",
            "location":         plan.get("location") or "",
            "os_type":          os_type(plan),
            "kind":             plan.get("kind") or "",
            "win_container":    is_windows_container(plan),
            "sku":              sku_label(sku),
            "sku_name":         sku.get("name") or "",
            "sku_tier":         sku.get("tier") or "Unknown",
            "sku_size":         sku.get("size") or "",
            "capacity":         sku.get("capacity") or 0,
            "num_sites":        plan.get("numberOfSites", 0) or 0,
            "zone_redundant":   zone_redundant_flag(plan),
            "plan_resource_id": plan.get("id") or "",
            "sku_family":       SKU_FAMILY.get(sku_name, "Unknown"),
            # Metrics — Phase 2
            "cpu_peak":         None,
            "mem_peak":         None,
            # Cost / billing — Phase 3
            "cost":             None,
            "currency":         "N/A",
            "qty":              None,
            "od_rate":          None,
            "reserved_frac":    None,
            "billed_sku":       None,
            # Compatibility
            "pv4_region_ok":    None,   # Pv4 not emitted in JSON; kept for compute parity
            "vnet_integrated":  False,
            # Pricing + recommendation — Phase 5
            "eff_rate":         None,
            "retail_cur":       None,
            "discount_factor":  None,
            "pricing_basis":    None,
            "current_price":    None,
            "is_legacy":        False,
            "pv3_target":       None,
            "pv3_price":        None,
            "pv3_retail":       None,
            "pv3_saving_hr":    None,
            "pv3_saving_mo":    None,
            "pv3_baseline_mo":  None,
            "pv3_target_mo":    None,
            "pv3_saving_pct":   None,
            "pv3_impact":       None,
            "pv3_proj_mem":     None,
            # Pv4 internal-only (never emitted)
            "pv4_target":       None,
            "pv4_price":        None,
            "pv4_retail":       None,
            "pv4_saving_hr":    None,
            "pv4_saving_mo":    None,
            "pv4_target_mo":    None,
            "pv4_saving_pct":   None,
            "pv4_vs_pv3_hr":    None,
            "pv4_eligible":     False,
            "pv4_blocked":      "",
        })
    LOG.log(f"[{sub_name}] {len(plans)} plan(s), {len(candidates)} dedicated candidate(s)")
    return {"sub_id": sub_id, "sub_name": sub_name,
            "total_plans": len(plans), "candidates": candidates}


# ── Phase 2: Metrics ──────────────────────────────────────────────────────────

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
        ["monitor", "metrics", "list",
         "--resource", plan_id,
         "--metric", "CpuPercentage", "MemoryPercentage",
         "--aggregation", "Maximum",
         "--interval", INTERVAL,
         "--start-time", start,
         "--end-time", end],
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


# ── Phase 3: Cost Management (detailed: rate + reserved split) ─────────────────

def get_sub_cost_map(sub_id: str, cm_start: str, cm_end: str) -> dict[str, dict]:
    """Per-plan billing facts — one grouped call per sub.
    {plan_resource_id_lower: {cost, currency, qty, od_rate, reserved_frac, billed_sku}}.
    Rate from the DOMINANT compute meter (by usage), on-demand hours only."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{cm_start}T00:00:00Z", "to": f"{cm_end}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {
                "totalCost": {"name": "Cost", "function": "Sum"},
                "totalQty":  {"name": "UsageQuantity", "function": "Sum"},
            },
            "grouping": [
                {"type": "Dimension", "name": "ResourceId"},
                {"type": "Dimension", "name": "Meter"},
                {"type": "Dimension", "name": "PricingModel"},
            ],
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
    if not result:
        return {}
    props = result.get("properties", {})
    rows, cols = props.get("rows", []), [c["name"] for c in props.get("columns", [])]
    if not rows or not cols or "ResourceId" not in cols:
        return {}
    ci = cols.index("Cost") if "Cost" in cols else None
    qi = cols.index("UsageQuantity") if "UsageQuantity" in cols else None
    ri = cols.index("ResourceId")
    mi = cols.index("Meter") if "Meter" in cols else None
    pi = cols.index("PricingModel") if "PricingModel" in cols else None
    ui = cols.index("Currency") if "Currency" in cols else None

    raw: dict[str, dict] = {}
    for row in rows:
        rid = str(row[ri]).lower()
        if not rid:
            continue
        cost  = float(row[ci]) if ci is not None and row[ci] is not None else 0.0
        qty   = float(row[qi]) if qi is not None and row[qi] is not None else 0.0
        meter = (str(row[mi]) if mi is not None and row[mi] is not None else "")
        pm    = (str(row[pi]) if pi is not None and row[pi] is not None else "")
        cur   = (str(row[ui]) if ui is not None and row[ui] is not None else "N/A")
        e = raw.setdefault(rid, {"cost": 0.0, "currency": "N/A", "meters": {}})
        e["cost"] += cost
        if cur and cur != "N/A":
            e["currency"] = cur
        md = e["meters"].setdefault(meter, {"cost": 0.0, "qty": 0.0, "od_cost": 0.0, "od_qty": 0.0})
        md["cost"] += cost
        md["qty"]  += qty
        if pm.lower().replace(" ", "") == "ondemand":
            md["od_cost"] += cost
            md["od_qty"]  += qty

    out: dict[str, dict] = {}
    for rid, e in raw.items():
        dom_meter, md = max(e["meters"].items(),
                            key=lambda kv: kv[1]["qty"], default=("", None))
        od_rate = (md["od_cost"] / md["od_qty"]) if md and md["od_qty"] > 0 else None
        reserved_frac = (round(1 - md["od_qty"] / md["qty"], 4)
                         if md and md["qty"] > 0 else None)
        out[rid] = {
            "cost":          round(e["cost"], 4),
            "currency":      e["currency"],
            "qty":           round(md["qty"], 2) if md else 0.0,
            "od_rate":       round(od_rate, 6) if od_rate is not None else None,
            "reserved_frac": reserved_frac,
            "billed_sku":    _meter_sku(dom_meter),
        }
    return out


# ── Phase 4: Retail Prices API (public, OS-aware, PAYG only) ──────────────────

_price_cache: dict[tuple[str, str], dict[str, dict[str, float]]] = {}
_price_lock  = threading.Lock()


def fetch_region_prices(region: str, currency: str = "USD") -> dict[str, dict[str, float]]:
    """{os: {normalised_sku: hourly_retail_price}} for App Service in a region+currency."""
    key = (region, currency)
    with _price_lock:
        if key in _price_cache:
            return _price_cache[key]

    prices: dict[str, dict[str, float]] = {"Windows": {}, "Linux": {}}
    flt = (f"serviceName eq 'Azure App Service' and armRegionName eq '{_arm_region(region)}' "
           f"and priceType eq 'Consumption'")
    url: str | None = ("https://prices.azure.com/api/retail/prices?"
                       + urllib.parse.urlencode({"$filter": flt, "currencyCode": currency}))
    try:
        while url:
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read().decode())
            for item in data.get("Items", []):
                if item.get("reservationTerm"):
                    continue
                sku   = _norm(item.get("skuName", ""))
                price = item.get("retailPrice")
                if not sku or price is None or price <= 0:
                    continue
                blob   = f"{item.get('productName','')} {item.get('meterName','')}".lower()
                os_key = "Linux" if "linux" in blob else "Windows"
                bucket = prices[os_key]
                if sku not in bucket or price < bucket[sku]:
                    bucket[sku] = float(price)
            url = data.get("NextPageLink")
    except Exception as exc:
        LOG.log(f"  WARN: retail price fetch failed for {region}/{currency}: {str(exc)[:100]}")

    with _price_lock:
        _price_cache[key] = prices
    return prices


def _price_of(region: str, currency: str, os_t: str, sku: str) -> float | None:
    return _price_cache.get((region, currency), {}).get(os_t, {}).get(_norm(sku))


# ── Phase 5: VNet integration ─────────────────────────────────────────────────

def get_vnet_plan_ids(sub_id: str) -> set[str]:
    apps = az(["webapp", "list"], subscription_id=sub_id) or []
    vnet_plans: set[str] = set()
    for app in apps:
        if app.get("virtualNetworkSubnetId"):
            plan_id = (app.get("serverFarmId") or "").lower()
            if plan_id:
                vnet_plans.add(plan_id)
    return vnet_plans


# ── Phase 6: Modernisation recommendation (Pv3 stable; Pv4 computed, not emitted) ──

def compute_recommendation(c: dict, avg_discount: dict[str, float]) -> None:
    """Price the plan + its Pv3 target from the client's OWN billing data.
    current effective rate = on-demand cost / on-demand hours; discount factor =
    rate / list retail; target price = target list retail x factor. Generic across
    MCA/CSP/EA/PAYG. avg_discount is the tenant-median fallback for un-billed plans."""
    sku    = _norm(c["sku_name"])
    os_t   = c["os_type"]
    region = c["location"]
    cur     = c["currency"] if c["currency"] and c["currency"] != "N/A" else "USD"
    eff_cap = c["capacity"] if c["capacity"] and c["capacity"] > 0 else 1

    retail_cur = _price_of(region, cur, os_t, sku)
    c["retail_cur"] = retail_cur
    od_rate    = c["od_rate"]
    billed_sku = c.get("billed_sku") or ""
    sku_match  = (not billed_sku) or (billed_sku == sku)
    use_real   = od_rate is not None and sku_match

    if use_real and retail_cur:
        eff_rate, factor = od_rate, od_rate / retail_cur
        basis = "billing (on-demand)"
    elif retail_cur is not None:
        factor   = avg_discount.get(cur)
        eff_rate = retail_cur * factor if factor else retail_cur
        if od_rate is not None and not sku_match:
            basis = "retail x tenant-avg (resized since billing)"
        elif factor:
            basis = "retail x tenant-avg discount"
        else:
            basis = "retail (list)"
    elif use_real:
        eff_rate, factor = od_rate, avg_discount.get(cur)
        basis = "billing (on-demand); target via tenant-avg discount"
    else:
        eff_rate = factor = None
        basis = "unpriced"

    c["eff_rate"]        = round(eff_rate, 6) if eff_rate is not None else None
    c["discount_factor"] = round(factor, 4) if factor is not None else None
    c["pricing_basis"]   = basis
    c["current_price"]   = c["eff_rate"]

    c["is_legacy"] = (c["sku_family"] in LEGACY_FAMILIES) and (sku in MODERNIZATION_MAP)
    if not c["is_legacy"]:
        return

    def _target_rate(target_sku: str) -> tuple[float | None, float | None]:
        rt = _price_of(region, cur, os_t, target_sku)
        if rt is None:
            return None, None
        return (rt * factor if factor is not None else rt), rt

    tmap = MODERNIZATION_MAP[sku]

    # ── STABLE: Premium v3 ────────────────────────────────────────────────────
    pv3_sku = tmap["pv3"]
    pv3_eff, pv3_retail = _target_rate(pv3_sku)
    c["pv3_target"] = pv3_sku
    c["pv3_price"]  = round(pv3_eff, 6) if pv3_eff is not None else None
    c["pv3_retail"] = pv3_retail
    if eff_rate is not None and pv3_eff is not None:
        delta = eff_rate - pv3_eff
        c["pv3_saving_hr"]   = round(delta, 4)
        c["pv3_baseline_mo"] = round(eff_rate * eff_cap * HOURS_PER_MONTH, 2)
        c["pv3_target_mo"]   = round(pv3_eff * eff_cap * HOURS_PER_MONTH, 2)
        c["pv3_saving_mo"]   = round(delta * eff_cap * HOURS_PER_MONTH, 2)
        c["pv3_saving_pct"]  = round(delta / eff_rate * 100, 1) if eff_rate > 0 else None
        c["pv3_impact"]      = ("Saving" if c["pv3_saving_mo"] > 0
                                else "Higher cost (HW refresh)" if c["pv3_saving_mo"] < 0
                                else "Neutral")

    cur_spec, pv3_spec = SKU_SPEC.get(sku), SKU_SPEC.get(pv3_sku)
    if c["mem_peak"] is not None and cur_spec and pv3_spec and pv3_spec[1] > 0:
        c["pv3_proj_mem"] = round(c["mem_peak"] * cur_spec[1] / pv3_spec[1], 1)

    # ── Premium v4 (computed for parity only; NOT emitted in JSON) ────────────
    pv4_sku = tmap["pv4"]
    pv4_eff, pv4_retail = _target_rate(pv4_sku)
    c["pv4_target"] = pv4_sku
    c["pv4_price"]  = round(pv4_eff, 6) if pv4_eff is not None else None
    c["pv4_retail"] = pv4_retail
    if eff_rate is not None and pv4_eff is not None:
        d4 = eff_rate - pv4_eff
        c["pv4_saving_hr"]  = round(d4, 4)
        c["pv4_target_mo"]  = round(pv4_eff * eff_cap * HOURS_PER_MONTH, 2)
        c["pv4_saving_mo"]  = round(d4 * eff_cap * HOURS_PER_MONTH, 2)
        c["pv4_saving_pct"] = round(d4 / eff_rate * 100, 1) if eff_rate > 0 else None
    if pv3_eff is not None and pv4_eff is not None:
        c["pv4_vs_pv3_hr"] = round(pv4_eff - pv3_eff, 4)


# ── Window: rolling last N days ───────────────────────────────────────────────

def last_n_days(now: datetime, days: int) -> tuple[str, str, str, str, str]:
    start = now - timedelta(days=days)
    return (
        start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        start.strftime("%Y-%m-%d"),
        now.strftime("%Y-%m-%d"),
        f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})",
    )


# ── Recommendation mapping ────────────────────────────────────────────────────

def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def to_recommendation(c: dict, period_label: str) -> dict:
    """Map one legacy candidate to the shared recommendation shape (Pv3 stable path)."""
    cur = _currency(c)
    saving = c.get("pv3_saving_mo")
    cur_sku = c["sku_name"] or c["sku"]

    description = (f"Modernize App Service Plan '{c['plan_name']}' from legacy "
                   f"{cur_sku} ({c['sku_family']}) to core-equivalent Premium v3 "
                   f"{c['pv3_target']}. ")
    if saving is not None and saving > 0:
        description += f"Estimated saving ~{saving:.2f} {cur}/month at the client's effective rate."
    elif saving is not None and saving < 0:
        description += (f"This is a hardware refresh costing ~{abs(saving):.2f} {cur}/month more, "
                        f"moving off obsolete hardware (more RAM, stable outbound IPs).")
    else:
        description += "Savings could not be priced from billing/retail data."

    return {
        "subscriptionId":   c["sub_id"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["plan_resource_id"],
        "resourceName":     c["plan_name"],
        "region":           _arm_region(c["location"]),
        "action":           "migrate_to_premium_v3",
        "currentConfig": {
            "sku":               c["sku_name"],
            "skuTier":           c["sku_tier"],
            "skuSize":           c["sku_size"],
            "skuFamily":         c["sku_family"],
            "osType":            c["os_type"],
            "instances":         c["capacity"],
            "appCount":          c["num_sites"],
            "cpuPeakPercent":    c["cpu_peak"],
            "memoryPeakPercent": c["mem_peak"],
            "zoneRedundant":     c["zone_redundant"],
            "vnetIntegrated":    c["vnet_integrated"],
        },
        # recommendedConfig mirrors currentConfig's keys exactly (post-migration state).
        # Same vCPU count, so CPU% is unchanged; memory% drops (bigger RAM denominator).
        # Directives (action/requiresReview) and non-state extras live in metadata.
        "recommendedConfig": {
            "sku":               c["pv3_target"],
            "skuTier":           "PremiumV3",
            "skuSize":           c["pv3_target"],
            "skuFamily":         "Pv3",
            "osType":            c["os_type"],
            "instances":         c["capacity"],
            "appCount":          c["num_sites"],
            "cpuPeakPercent":    c["cpu_peak"],
            "memoryPeakPercent": c["pv3_proj_mem"],
            "zoneRedundant":     c["zone_redundant"],
            "vnetIntegrated":    c["vnet_integrated"],
        },
        "potentialSavings": saving,
        "currency":         cur,
        "description":      description,
        "metadata": {
            "script":               SCRIPT_NAME,
            "requiresReview":       True,
            "sameCoreCount":        True,
            "modernizationPath":    "PremiumV3Stable",
            "isLegacy":             c["is_legacy"],
            "currentEffectiveRate": c["eff_rate"],
            "targetEffectiveRate":  c["pv3_price"],
            "currentMonthlyCost":   c["pv3_baseline_mo"],
            "targetMonthlyCost":    c["pv3_target_mo"],
            "savingPercent":        c["pv3_saving_pct"],
            "costImpact":           c["pv3_impact"],
            "pricingBasis":         c["pricing_basis"],
            "discountFactor":       c["discount_factor"],
            "reservedFraction":     c["reserved_frac"],
            "billedSku":            c["billed_sku"],
            "billedCostWindow":     round(c["cost"], 2) if c.get("cost") is not None else None,
            "resourceGroup":        c["resource_group"],
            "costWindow":           period_label,
        },
    }


# ── Analysis ───────────────────────────────────────────────────────────────────

def _rollup_savings(recommendations: list[dict]) -> tuple[dict[str, float], float, str]:
    """Per-currency positive-saving rollup — cross-currency sums are meaningless, so a
    GBP saving is never added to a USD one. Returns (saving_by_currency, scalar_total,
    scalar_currency); the scalar describes only the tenant's primary currency (the one
    with the most recommendations, tie-broken by amount), never a mixed sum."""
    by_currency: dict[str, float] = defaultdict(float)
    counts:      dict[str, int]   = defaultdict(int)
    for r in recommendations:
        counts[r["currency"]] += 1
        s = r["potentialSavings"]
        if isinstance(s, (int, float)) and s > 0:
            by_currency[r["currency"]] += s
    saving_by_currency = {cur: round(v, 2) for cur, v in sorted(by_currency.items())}
    if saving_by_currency:
        currency = max(saving_by_currency, key=lambda k: (counts[k], saving_by_currency[k]))
        total    = saving_by_currency[currency]
    else:
        total    = 0.0
        currency = next((r["currency"] for r in recommendations
                         if r["currency"] not in ("N/A", "")), "USD")
    return saving_by_currency, total, currency


def analyze(subs: list[dict], days: int, include_hw_refresh: bool, strict: bool) -> tuple[list[dict], dict]:
    now = datetime.now(timezone.utc)
    m_start, m_end, cm_start, cm_end, period_label = last_n_days(now, days)
    LOG.log(f"Window: {period_label}  (metrics {m_start}->{m_end})")

    failed: list[dict] = []

    # ── Phase 1: Discovery ───────────────────────────────────────────────────
    LOG.log(f"=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates:    list[dict] = []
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
    LOG.log(f"Phase 1 done — {len(candidates)} dedicated plan(s) found.")

    if not candidates:
        metadata = _empty_metadata(period_label, days, sub_summaries, strict, failed)
        return [], metadata

    # ── Phase 2: Metrics ─────────────────────────────────────────────────────
    LOG.log(f"=== Phase 2: Metrics — {len(candidates)} plan(s) ===")
    done = [0]; dlock = threading.Lock()

    def fetch_metrics(c: dict) -> None:
        peaks = get_plan_peaks(c["plan_resource_id"], c["sub_id"], m_start, m_end)
        c["cpu_peak"] = peaks["CpuPercentage"]
        c["mem_peak"] = peaks["MemoryPercentage"]
        with dlock:
            done[0] += 1
            if done[0] % 50 == 0 or done[0] == len(candidates):
                LOG.log(f"  measured {done[0]}/{len(candidates)}")

    with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
        futs2 = {ex.submit(fetch_metrics, c): c for c in candidates}
        for fut in as_completed(futs2):
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR metrics {futs2[fut]['plan_name']}: {exc}")

    # ── Phase 3: Cost ────────────────────────────────────────────────────────
    unique_subs = sorted({c["sub_id"] for c in candidates})
    LOG.log(f"=== Phase 3: Cost — {len(unique_subs)} sub(s) ===")
    cost_maps: dict[str, dict] = {}
    clock = threading.Lock()

    def fetch_cost(sid: str) -> None:
        cmap = get_sub_cost_map(sid, cm_start, cm_end)
        with clock:
            cost_maps[sid] = cmap

    with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
        futs3 = {ex.submit(fetch_cost, sid): sid for sid in unique_subs}
        for fut in as_completed(futs3):
            sid = futs3[fut]
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR cost {sid[:8]}: {exc}")
                failed.append({"subscriptionId": sid, "phase": "cost", "error": str(exc)[:200]})
                if strict:
                    raise

    sub_currency: dict[str, str] = {}
    for sid, cmap in cost_maps.items():
        ccount: dict[str, int] = defaultdict(int)
        for e in cmap.values():
            if e.get("currency") and e["currency"] != "N/A":
                ccount[e["currency"]] += 1
        if ccount:
            sub_currency[sid] = max(ccount, key=ccount.get)

    for c in candidates:
        e = cost_maps.get(c["sub_id"], {}).get(c["plan_resource_id"].lower())
        if e:
            c["cost"]          = e["cost"]
            c["currency"]      = (e["currency"] if e["currency"] != "N/A"
                                  else sub_currency.get(c["sub_id"], "N/A"))
            c["qty"]           = e["qty"]
            c["od_rate"]       = e["od_rate"]
            c["reserved_frac"] = e["reserved_frac"]
            c["billed_sku"]    = e["billed_sku"]
        else:
            c["currency"] = sub_currency.get(c["sub_id"], "N/A")

    # ── Phase 4: Retail prices (OS-aware, in each billing currency) ───────────
    def _pcur(c: dict) -> str:
        return c["currency"] if c["currency"] not in (None, "N/A") else "USD"

    combos = sorted({(c["location"], _pcur(c)) for c in candidates if c["location"]})
    currencies = sorted({cc for _, cc in combos})
    LOG.log(f"=== Phase 4: Retail prices — {len(combos)} region×currency combo(s) "
            f"[{', '.join(currencies)}] ===")
    for region, cc in combos:
        pm = fetch_region_prices(region, cc)
        LOG.log(f"  [{region}/{cc}] Win:{len(pm['Windows'])} Linux:{len(pm['Linux'])} SKU price(s)")

    # ── Phase 5: VNet integration ────────────────────────────────────────────
    LOG.log(f"=== Phase 5: VNet integration — {len(unique_subs)} sub(s) ===")
    vnet_maps: dict[str, set[str]] = {}
    vlock = threading.Lock()

    def fetch_vnet(sid: str) -> None:
        ids = get_vnet_plan_ids(sid)
        with vlock:
            vnet_maps[sid] = ids

    with ThreadPoolExecutor(max_workers=MAX_SUB_WORKERS) as ex:
        futs5 = {ex.submit(fetch_vnet, sid): sid for sid in unique_subs}
        for fut in as_completed(futs5):
            sid = futs5[fut]
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR vnet {sid[:8]}: {exc}")
                failed.append({"subscriptionId": sid, "phase": "vnet", "error": str(exc)[:200]})
                if strict:
                    raise

    for c in candidates:
        vnet_ids = vnet_maps.get(c["sub_id"], set())
        c["vnet_integrated"] = c["plan_resource_id"].lower() in vnet_ids

    # ── Phase 6: Recommendations ─────────────────────────────────────────────
    LOG.log("=== Phase 6: Modernisation recommendations ===")
    _factors: dict[str, list[float]] = defaultdict(list)
    for c in candidates:
        if c["od_rate"]:
            bsku = c.get("billed_sku") or ""
            if bsku and bsku != _norm(c["sku_name"]):
                continue
            rt = _price_of(c["location"], _pcur(c), c["os_type"], _norm(c["sku_name"]))
            if rt and rt > 0:
                _factors[_pcur(c)].append(c["od_rate"] / rt)
    avg_discount = {cur: round(statistics.median(v), 4) for cur, v in _factors.items() if v}

    for c in candidates:
        compute_recommendation(c, avg_discount)

    legacy = [c for c in candidates if c["is_legacy"]]
    if include_hw_refresh:
        emit = legacy
    else:
        emit = [c for c in legacy if c["pv3_saving_mo"] is not None and c["pv3_saving_mo"] > 0]

    recommendations = [to_recommendation(c, period_label) for c in emit]
    # Sort by currency first, then saving desc — never rank a GBP saving against a USD one.
    recommendations.sort(key=lambda r: (r["currency"] or "", -((r["potentialSavings"] or -1e18))))
    saving_by_currency, total_save, currency = _rollup_savings(recommendations)

    metadata = {
        "script":                           SCRIPT_NAME,
        "modernizationPath":                "PremiumV3Stable",
        "window":                           period_label,
        "windowDays":                       days,
        "subscriptionsScanned":             len(sub_summaries),
        "dedicatedPlansScanned":            len(candidates),
        "legacyPlansFound":                 len(legacy),
        "recommendations":                  len(recommendations),
        "includeHardwareRefresh":           include_hw_refresh,
        "estimatedMonthlySaving":           round(total_save, 2),
        "currency":                         currency,
        "estimatedMonthlySavingByCurrency": saving_by_currency,
        "tenantMedianDiscount":             avg_discount,
        "strict":                           strict,
        "failedSubscriptions":              failed,
    }
    _bits = ", ".join(f"{v:.2f} {k}" for k, v in saving_by_currency.items()) or "0"
    LOG.log(f"Modernization: {len(recommendations)} recommendation(s), savings/mo: {_bits}")
    return recommendations, metadata


def _empty_metadata(period_label, days, sub_summaries, strict, failed) -> dict:
    return {
        "script":                 SCRIPT_NAME,
        "modernizationPath":      "PremiumV3Stable",
        "window":                 period_label,
        "windowDays":             days,
        "subscriptionsScanned":   len(sub_summaries),
        "dedicatedPlansScanned":  0,
        "legacyPlansFound":       0,
        "recommendations":        0,
        "includeHardwareRefresh": False,
        "estimatedMonthlySaving": 0.0,
        "currency":               "USD",
        "estimatedMonthlySavingByCurrency": {},
        "tenantMedianDiscount":   {},
        "strict":                 strict,
        "failedSubscriptions":    failed,
    }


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
    p = argparse.ArgumentParser(
        description="Emit App Service modernisation (legacy -> Premium v3) recommendations as JSON."
    )
    p.add_argument("--test", action="store_true",
                   help="Run on the single richest subscription only.")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--days", type=int, default=30, help="Metric/cost window in days (default 30).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--include-hardware-refresh", action="store_true",
                   help="Also emit legacy plans whose Pv3 move is neutral/costs more or is unpriced. "
                        "Default: only positive-saving Pv3 rows.")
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


def select_subscriptions(args: argparse.Namespace, subs: list[dict]) -> list[dict]:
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

    recommendations, metadata = analyze(subs, args.days, args.include_hardware_refresh, args.strict)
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
        out = f"modernization_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
