#!/usr/bin/env python3
"""
modernization.py

App Service Plan modernisation analyser for production FinOps decisions.

This is a superset of getAppServiceData.py: it extracts the same KPIs across the
tenant AND turns them into actionable modernisation recommendations with real,
API-sourced savings. It is built for production workloads where the output drives
business decisions, so NOTHING is assumed — every number comes from a live API:

  Plan inventory ……… az appservice plan list
  Utilisation ……………… az monitor metrics list   (CpuPercentage / MemoryPercentage)
  Billed cost+usage … Microsoft.CostManagement (az rest) — Cost, UsageQuantity,
                      PricingModel, Currency  (the client's real rates)
  Retail pricing …………… Azure Retail Prices API (prices.azure.com), OS-aware, in
                      the billing currency  (discount factor + target list price)
  Pv4 availability ……… az appservice list-locations --sku P1V4   (live, per region)
  VNet integration ……… az webapp list   (virtualNetworkSubnetId)

Recommendation model
--------------------
Legacy tiers (Standard, Premium v2) are obsolete hardware. We move them to a
core-equivalent target so the plan keeps the same vCPU count and is never
under-provisioned by the migration itself. Post-migration right-sizing is
deliberately left to overprovisioned.py + rightsizer.py.

  • STABLE  →  Premium v3   (always recommended; cheaper on PAYG, more RAM,
                             more instances, stable outbound IPs, GA everywhere)
  • ADVANCED → Premium v4   (kept in a SEPARATE sheet: not GA in every region,
                             AZ support is region-limited, dynamic outbound IPs,
                             no Windows-container support → architectural review)

  Core-equivalent map:  S1/P1V2→P0V3 · S2/P2V2→P1V3 · S3/P3V2→P2V3  (and the
  matching P0V4/P1V4/P2V4 for the advanced path).

Savings are computed from the client's OWN effective rates — each plan's
on-demand cost ÷ usage from Cost Management (net of MCA/CSP/EA discounts, in the
billing currency) — and the same negotiated discount is applied to the target
SKU's list price. For plain pay-as-you-go this collapses to a list comparison, so
the one code path is generic across MCA / CSP / EA / PAYG and any currency. See
the "Methodology" sheet for the full basis.

USAGE
-----
  python3 modernization.py                     # full tenant, last calendar month
  python3 modernization.py --test              # single richest subscription
  python3 modernization.py --sub "Prod"        # one named subscription
  python3 modernization.py --current-month     # MTD instead of last full month
  python3 modernization.py --config-dir ~/.eptura
  python3 modernization.py --output report.xlsx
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
INTERVAL         = "PT1H"

# Azure-standard hours/month for PAYG monthly projection (8760 / 12 = 730).
# Microsoft's own pricing calculator uses 730; we label every monthly figure with it.
HOURS_PER_MONTH = 730

# ── Pv4 regions with availability-zone support ────────────────────────────────
# Microsoft does not expose a live per-SKU AZ-availability API for App Service, so
# this set is sourced from the "Configure Premium v4" docs (verified 2026-06) and is
# the ONLY value in this tool not pulled from a live API. It is informational in the
# advanced sheet — region availability itself IS fetched live (list-locations).
# ARM region codes (lowercase, no spaces).
PV4_AZ_REGIONS: frozenset[str] = frozenset({
    "australiaeast", "canadacentral", "eastasia", "francecentral",
    "germanywestcentral", "indonesiacentral", "italynorth", "koreacentral",
    "norwayeast", "polandcentral", "southafricanorth", "spaincentral",
    "swedencentral", "switzerlandnorth", "uaenorth", "uksouth",
})

# ── SKU → family ──────────────────────────────────────────────────────────────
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

# ── Legacy → modern mapping ───────────────────────────────────────────────────
# Families Azure flags as legacy (obsolete Dv2/Dv3-class hardware) that have a
# clean dedicated-tier modernisation path. Isolated (ASE) is intentionally out of
# scope — its migration is an environment-level rebuild, not a SKU swap.
LEGACY_FAMILIES: frozenset[str] = frozenset({"S", "Pv2"})

# Core-equivalent target per legacy SKU: same vCPU count so the migration alone
# never under-provisions the plan. Further right-sizing is left to rightsizer.py.
MODERNIZATION_MAP: dict[str, dict[str, str]] = {
    "S1":   {"pv3": "P0V3", "pv4": "P0V4"},
    "S2":   {"pv3": "P1V3", "pv4": "P1V4"},
    "S3":   {"pv3": "P2V3", "pv4": "P2V4"},
    "P1V2": {"pv3": "P0V3", "pv4": "P0V4"},
    "P2V2": {"pv3": "P1V3", "pv4": "P1V4"},
    "P3V2": {"pv3": "P2V3", "pv4": "P2V4"},
}

# Fixed Azure-published hardware specs (vCPU, GB RAM). Deterministic SKU
# definitions — identical to rightsizer.py's SKU_CATALOG so all tools agree.
# Used only to project the post-upgrade memory reading. verified: 2026-06.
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


# ── SKU / plan helpers ────────────────────────────────────────────────────────

def _norm(sku: str) -> str:
    """Normalise a SKU name so 'P2 v3', 'p2v3', 'P2V3' all collapse to 'P2V3'."""
    return "".join((sku or "").split()).upper()


def _arm_region(region: str) -> str:
    """Azure display name → ARM region code: 'UK South' → 'uksouth'."""
    return "".join((region or "").split()).lower()


_METER_DROP = {"app", "plan", "linux", "windows", "instance", "hour", "hours"}


def _meter_sku(meter: str) -> str:
    """Cost-Management meter name → normalised SKU: 'P3 v3 App' → 'P3V3'."""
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
    """`reserved=True` is the authoritative Linux marker; `kind` backs it up."""
    if plan.get("reserved") is True or "linux" in (plan.get("kind") or "").lower():
        return "Linux"
    return "Windows"


def is_windows_container(plan: dict) -> bool:
    """Plans running Windows containers have hyperV=True (Hyper-V isolation)."""
    return bool(plan.get("hyperV", False))


def zone_redundant_flag(plan: dict) -> bool | None:
    """Return zone redundancy state; None if the property is absent from CLI output."""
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


# ── Phase 0: Pv4 region list ─────────────────────────────────────────────────

def get_pv4_supported_regions() -> frozenset[str]:
    """One ARM call — returns ARM region codes where P1V4 is available (live)."""
    LOG.log("Fetching Pv4 supported regions …")
    result = az(["appservice", "list-locations", "--sku", "P1V4"])
    if not result:
        LOG.log("  WARN: could not determine Pv4 region availability — will mark as Unknown")
        return frozenset()
    regions: set[str] = set()
    for loc in result:
        name = (loc.get("name") if isinstance(loc, dict) else str(loc)) or ""
        if name:
            regions.add(_arm_region(name))
    LOG.log(f"  Pv4 available in {len(regions)} region(s)")
    return frozenset(regions)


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
            # Subscription
            "sub_id":           sub_id,
            "sub_name":         sub_name,
            # Plan identity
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
            # SKU classification
            "sku_family":       SKU_FAMILY.get(sku_name, "Unknown"),
            # Metrics — filled in Phase 2
            "cpu_peak":         None,
            "mem_peak":         None,
            # Cost / billing — filled in Phase 3
            "cost":             None,
            "currency":         "N/A",
            "qty":              None,
            "od_rate":          None,
            "reserved_frac":    None,
            "billed_sku":       None,
            # Compatibility — filled in Phase 5
            "pv4_region_ok":    None,
            "pv4_az_ok":        None,
            "vnet_integrated":  False,
            # Pricing + recommendation — filled in Phase 6 (all in billing currency)
            "eff_rate":         None,   # effective current on-demand rate
            "retail_cur":       None,   # list retail for current SKU
            "discount_factor":  None,   # eff_rate / retail (negotiated level vs list)
            "pricing_basis":    None,
            "current_price":    None,   # alias of eff_rate (kept for downstream use)
            "is_legacy":        False,
            "pv3_target":       None,
            "pv3_price":        None,   # effective Pv3 rate
            "pv3_retail":       None,
            "pv3_saving_hr":    None,
            "pv3_saving_mo":    None,
            "pv3_baseline_mo":  None,
            "pv3_target_mo":    None,
            "pv3_saving_pct":   None,
            "pv3_impact":       None,
            "pv3_proj_mem":     None,
            "pv4_target":       None,
            "pv4_price":        None,   # effective Pv4 rate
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


# ── Phase 3: Cost Management ──────────────────────────────────────────────────

def get_sub_cost_map(sub_id: str, cm_start: str, cm_end: str) -> dict[str, dict]:
    """Per-plan billing facts from Cost Management — one grouped call per sub.

    Returns {plan_resource_id_lower: {cost, currency, qty, od_rate, reserved_frac,
    billed_sku}}. The rate is derived from the plan's DOMINANT compute meter (by
    usage) so unrelated meters / different units can't pollute it, and only
    on-demand hours feed it (a migrated plan won't inherit a reservation).
    `billed_sku` is the SKU the plan was actually billed as in the window — compared
    downstream against the current SKU to catch plans resized since billing (whose
    stale rate would otherwise be matched against the wrong list price).

    Grouping by Meter + PricingModel makes both possible; Cost, UsageQuantity and
    Currency come back as columns. Generic across MCA / CSP / EA / pay-as-you-go.
    """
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

    # rid -> {cost(total), currency, meters: {meter: {cost, qty, od_cost, od_qty}}}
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

# {(region_display, currency): {"Windows": {sku: rate}, "Linux": {sku: rate}}}
_price_cache: dict[tuple[str, str], dict[str, dict[str, float]]] = {}
_price_lock  = threading.Lock()


def fetch_region_prices(region: str, currency: str = "USD") -> dict[str, dict[str, float]]:
    """Return {os: {normalised_sku: hourly_retail_price}} for App Service in a region.

    Fetched in the requested billing `currency` so the comparison matches what the
    client is actually invoiced in (GBP, EUR, USD …). OS-aware because App Service
    Windows prices include the OS licence and differ from Linux for the same SKU.
    Consumption (PAYG list) only — reservations skipped. Cheapest meter per (os, sku).
    Cached per (region, currency).
    """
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
                if item.get("reservationTerm"):          # PAYG only — never reserved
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
    """OS-aware hourly retail price (in `currency`) from cache, or None if absent."""
    return _price_cache.get((region, currency), {}).get(os_t, {}).get(_norm(sku))


# ── Phase 5: VNet integration ─────────────────────────────────────────────────

def get_vnet_plan_ids(sub_id: str) -> set[str]:
    """Return set of plan resource IDs (lowercase) with at least one VNet-integrated app."""
    apps = az(["webapp", "list"], subscription_id=sub_id) or []
    vnet_plans: set[str] = set()
    for app in apps:
        if app.get("virtualNetworkSubnetId"):
            plan_id = (app.get("serverFarmId") or "").lower()
            if plan_id:
                vnet_plans.add(plan_id)
    return vnet_plans


# ── Phase 6: Modernisation recommendation ─────────────────────────────────────

def compute_recommendation(c: dict, avg_discount: dict[str, float]) -> None:
    """Price the plan and its Pv3/Pv4 targets from the client's OWN billing data.

    Generic across MCA / CSP / EA / pay-as-you-go and any billing currency:
      * current effective rate = the plan's on-demand cost ÷ on-demand hours
        (their real negotiated rate per instance-hour, reservations excluded);
      * discount factor = that rate ÷ the SKU's list retail (same currency/OS/region);
      * target price     = the target SKU's list retail × that discount factor
        → the modern SKU priced at the client's own negotiated level.
    For plain PAYG the factor ≈ 1 and it collapses to a list-price comparison.
    `avg_discount[currency]` is the tenant-median factor, used only as a fallback
    when a plan has no on-demand usage (fully reserved) or no billed cost. Nothing
    is invented — when no price can be established the row stays unpriced.
    """
    sku    = _norm(c["sku_name"])
    os_t   = c["os_type"]                       # "Windows" | "Linux"
    region = c["location"]
    cur     = c["currency"] if c["currency"] and c["currency"] != "N/A" else "USD"
    eff_cap = c["capacity"] if c["capacity"] and c["capacity"] > 0 else 1

    retail_cur = _price_of(region, cur, os_t, sku)
    c["retail_cur"] = retail_cur
    od_rate    = c["od_rate"]
    billed_sku = c.get("billed_sku") or ""
    # Only trust the billed rate for THIS sku if the plan was billed as this sku in
    # the window (i.e. it was not resized since) — otherwise the stale rate would be
    # compared against the wrong list price.
    sku_match  = (not billed_sku) or (billed_sku == sku)
    use_real   = od_rate is not None and sku_match

    # Establish the effective current rate, the discount factor and the basis.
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

    # Projected memory reading after the upgrade (bigger RAM denominator).
    cur_spec, pv3_spec = SKU_SPEC.get(sku), SKU_SPEC.get(pv3_sku)
    if c["mem_peak"] is not None and cur_spec and pv3_spec and pv3_spec[1] > 0:
        c["pv3_proj_mem"] = round(c["mem_peak"] * cur_spec[1] / pv3_spec[1], 1)

    # ── ADVANCED: Premium v4 (separate sheet) ────────────────────────────────
    pv4_sku = tmap["pv4"]
    pv4_eff, pv4_retail = _target_rate(pv4_sku)
    region_ok  = c["pv4_region_ok"]            # live from list-locations (Phase 5)
    in_catalog = pv4_retail is not None
    c["pv4_target"] = pv4_sku
    c["pv4_price"]  = round(pv4_eff, 6) if pv4_eff is not None else None
    c["pv4_retail"] = pv4_retail

    blockers: list[str] = []
    if c["win_container"]:
        blockers.append("Windows containers unsupported on Pv4")
    if region_ok is False:
        blockers.append("Pv4 not available in region")
    if region_ok and not in_catalog:
        blockers.append(f"{pv4_sku} absent from region retail catalog")
    c["pv4_blocked"]  = "; ".join(blockers)
    c["pv4_eligible"] = (not blockers) and (region_ok is True) and in_catalog

    if eff_rate is not None and pv4_eff is not None:
        d4 = eff_rate - pv4_eff
        c["pv4_saving_hr"]  = round(d4, 4)
        c["pv4_target_mo"]  = round(pv4_eff * eff_cap * HOURS_PER_MONTH, 2)
        c["pv4_saving_mo"]  = round(d4 * eff_cap * HOURS_PER_MONTH, 2)
        c["pv4_saving_pct"] = round(d4 / eff_rate * 100, 1) if eff_rate > 0 else None
    if pv3_eff is not None and pv4_eff is not None:
        c["pv4_vs_pv3_hr"] = round(pv4_eff - pv3_eff, 4)


# ── Date windows ──────────────────────────────────────────────────────────────

def last_calendar_month(now: datetime) -> tuple[str, str, str, str, str]:
    """(metric_start, metric_end, cm_start, cm_end, label) for the previous month."""
    first_this = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    start_dt   = (first_this - timedelta(days=1)).replace(day=1)
    last_dt    = first_this - timedelta(days=1)
    return (
        start_dt.strftime("%Y-%m-%dT00:00:00Z"),
        first_this.strftime("%Y-%m-%dT00:00:00Z"),
        start_dt.strftime("%Y-%m-%d"),
        last_dt.strftime("%Y-%m-%d"),
        start_dt.strftime("%B %Y"),
    )


def current_month_to_date(now: datetime) -> tuple[str, str, str, str, str]:
    """Same tuple for the current month so far — handy for testing fresh plans."""
    first_this = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return (
        first_this.strftime("%Y-%m-%dT00:00:00Z"),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        first_this.strftime("%Y-%m-%d"),
        now.strftime("%Y-%m-%d"),
        first_this.strftime("%B %Y") + " (MTD)",
    )


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE  = "1F4E79"
_GREEN = "C6EFCE"
_AMBER = "FFE0B2"
_RED   = "FFC7CE"
_GREY  = "D9D9D9"


def _header(ws) -> None:
    f    = Font(bold=True, color="FFFFFF", size=11)
    fill = PatternFill("solid", fgColor=_BLUE)
    thin = Side(style="thin")
    b    = Border(left=thin, right=thin, top=thin, bottom=thin)
    for c in ws[1]:
        c.font, c.fill, c.border = f, fill, b
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    ws.row_dimensions[1].height = 30


def _row_fill(ws, rownum: int, fill) -> None:
    thin = Side(style="thin")
    b    = Border(left=thin, right=thin, top=thin, bottom=thin)
    for c in ws[rownum]:
        c.border    = b
        c.fill      = fill
        c.alignment = Alignment(wrap_text=True, vertical="center")


def _widths(ws, widths: list[float]) -> None:
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


def _f(v: Any) -> Any:
    if isinstance(v, bool):
        return "Yes" if v else "No"
    if isinstance(v, float):
        return round(v, 2)
    if v is None:
        return "n/a"
    return v


def _money(v: Any) -> Any:
    return round(v, 2) if isinstance(v, (int, float)) else "n/a"


def _rate(v: Any) -> Any:
    """Hourly rate — keep 4 dp (rates are small, e.g. 0.0931)."""
    return round(v, 4) if isinstance(v, (int, float)) else "n/a"


def _pct(frac: Any) -> Any:
    """0..1 fraction → percentage."""
    return round(frac * 100, 1) if isinstance(frac, (int, float)) else "n/a"


def _disc(factor: Any) -> Any:
    """Discount-factor (eff/retail) → 'percent off list'."""
    return round((1 - factor) * 100, 1) if isinstance(factor, (int, float)) else "n/a"


def _build_summary(wb, candidates, sub_summaries, account, period_label) -> None:
    ws = wb.active
    ws.title = "Summary"
    ws.append(["App Service Modernisation Analysis"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated",          datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID",          account.get("tenantId", "")])
    ws.append(["Active account",     account.get("name", "")])
    ws.append(["Metric/cost window", period_label])
    ws.append(["Savings basis", "Client EFFECTIVE rates from their own billing "
               "(on-demand cost ÷ usage), in the billing currency, × instances × "
               f"{HOURS_PER_MONTH} hrs/mo — generic across MCA/CSP/EA/PAYG."])
    ws.append([])

    legacy = [c for c in candidates if c["is_legacy"]]

    def pcur(c: dict) -> str:
        return c["currency"] if c["currency"] not in (None, "N/A") else "USD"

    ws.append(["HEADLINE", ""])
    ws.append(["Subscriptions scanned",        len(sub_summaries)])
    ws.append(["Total dedicated plans found",  len(candidates)])
    ws.append(["Legacy plans (Standard / Premium v2)", len(legacy)])
    ws.append([])

    ws.append(["STABLE RECOMMENDATION — Premium v3 (per billing currency)", ""])
    cur_set = sorted({pcur(c) for c in legacy if c["pv3_saving_mo"] is not None})
    if not cur_set:
        ws.append(["No priced legacy plans", ""])
    for cur in cur_set:
        rc   = [c for c in legacy if c["pv3_saving_mo"] is not None and pcur(c) == cur]
        nsav = sum(1 for c in rc if c["pv3_saving_mo"] > 0)
        ncst = sum(1 for c in rc if c["pv3_saving_mo"] < 0)
        save = round(sum(c["pv3_saving_mo"] for c in rc if c["pv3_saving_mo"] > 0), 2)
        cost = round(sum(c["pv3_saving_mo"] for c in rc if c["pv3_saving_mo"] < 0), 2)
        net  = round(save + cost, 2)
        ws.append([f"[{cur}] Cost-reducing ({nsav} plans)",
                   f"+{save:,.2f}/mo  (~{save*12:,.0f}/yr)"])
        ws.append([f"[{cur}] Hardware refresh — costs more ({ncst} plans)",
                   f"{cost:,.2f}/mo  (~{cost*12:,.0f}/yr)"])
        ws.append([f"[{cur}] NET", f"{net:,.2f}/mo  (~{net*12:,.0f}/yr)"])
    unpriced = sum(1 for c in legacy if c["pv3_saving_mo"] is None)
    if unpriced:
        ws.append(["Legacy plans not priced (no retail/billing match)", unpriced])
    ws.append(["Note", "Premium v2 → Pv3 reduces cost; Windows Standard → Pv3 is a hardware "
                       "refresh that costs MORE. Figures use the client's negotiated rates "
                       "(from billing), not list. See per-plan 'Pricing Basis' & Methodology."])
    ws.append([])

    pv4_elig = sum(1 for c in legacy if c["pv4_eligible"])
    ws.append(["ADVANCED OPTION — Premium v4 (separate sheet)", ""])
    ws.append(["Legacy plans Pv4-eligible (region + catalog OK)", pv4_elig])
    ws.append(["Legacy plans Pv4-blocked (region / OS / catalog)", len(legacy) - pv4_elig])
    ws.append(["Note", "Pv4 needs architectural review — see 'Pv4 (Advanced)' and 'Methodology' sheets"])
    ws.append([])

    for row in ws.iter_rows(min_col=1, max_col=1):
        v = row[0].value
        if isinstance(v, str) and v[:8] in ("HEADLINE", "STABLE R", "ADVANCED"):
            row[0].font = Font(bold=True, size=11, color=_BLUE)

    # Actual billed cost of legacy estate, by currency
    legacy_cost: dict[str, float] = defaultdict(float)
    for c in legacy:
        if c["cost"] is not None:
            legacy_cost[pcur(c)] += c["cost"]
    ws.append(["Current billed cost of legacy plans (actual, by currency)"])
    ws[f"A{ws.max_row}"].font = Font(bold=True)
    for cur, amt in sorted(legacy_cost.items()):
        ws.append([f"  {cur}", round(amt, 2)])
    ws.append([])

    ws.append(["Legacy breakdown by family"])
    hr = ws.max_row + 1
    ws.append(["Family", "Plans"])
    for cc in ws[hr + 1]:
        cc.font = Font(bold=True)
        cc.fill = PatternFill("solid", fgColor=_GREY)
    fam_count: dict[str, int] = defaultdict(int)
    for c in legacy:
        fam_count[c["sku_family"]] += 1
    for fam, n in sorted(fam_count.items(), key=lambda x: -x[1]):
        ws.append([fam, n])
    ws.append([])

    ws.append(["All dedicated plans by current SKU family"])
    hr2 = ws.max_row + 1
    ws.append(["Family", "Plans"])
    for cc in ws[hr2 + 1]:
        cc.font = Font(bold=True)
        cc.fill = PatternFill("solid", fgColor=_GREY)
    by_family: dict[str, int] = defaultdict(int)
    for c in candidates:
        by_family[c["sku_family"]] += 1
    for fam, total in sorted(by_family.items(), key=lambda x: -x[1]):
        ws.append([fam, total])
    ws.append([])

    ws.append(["Per-subscription breakdown"])
    hr3 = ws.max_row + 1
    ws.append(["Subscription", "Total Plans", "Dedicated", "Legacy"])
    for cc in ws[hr3 + 1]:
        cc.font = Font(bold=True)
        cc.fill = PatternFill("solid", fgColor=_GREY)
    by_sub: dict[str, dict] = {}
    for s in sub_summaries:
        by_sub[s["sub_name"]] = {"total": s["total_plans"], "dedicated": 0, "legacy": 0}
    for c in candidates:
        d = by_sub.get(c["sub_name"])
        if d:
            d["dedicated"] += 1
            if c["is_legacy"]:
                d["legacy"] += 1
    for sub, d in sorted(by_sub.items(), key=lambda x: -x[1]["legacy"]):
        ws.append([sub, d["total"], d["dedicated"], d["legacy"]])
    _widths(ws, [62, 26, 26, 12])


def _build_pv3_sheet(wb, candidates, period_label) -> None:
    ws = wb.create_sheet("Pv3 Modernisation (Stable)")
    cols = [
        "Subscription Name", "Resource Group", "Plan Name", "Location", "OS Type",
        "Current SKU", "Family", "Instances", "Apps",
        f"CPU Peak % ({period_label})", f"Memory Peak % ({period_label})",
        "Currency", f"Billed Cost ({period_label})", "Reserved % (now)",
        "Current Eff. Rate (/hr)", "Pricing Basis", "Discount vs Retail %",
        "→ Pv3 Target", "Pv3 Eff. Rate (/hr)",
        f"Current Eff. (/mo @ {HOURS_PER_MONTH}h)", f"Pv3 Eff. (/mo @ {HOURS_PER_MONTH}h)",
        "Est. Monthly Δ (/mo, − = costs more)", "Cost Impact", "Saving %",
        "Projected Mem % (post-upgrade)",
        "Zone Redundant", "VNet Integrated", "Plan Resource ID",
    ]
    ws.append(cols)
    _header(ws)

    legacy = [c for c in candidates if c["is_legacy"]]
    legacy.sort(key=lambda x: (-(x["pv3_saving_mo"] or -1e18), x["sub_name"], x["plan_name"]))
    for c in legacy:
        ws.append([
            c["sub_name"], c["resource_group"], c["plan_name"], c["location"], c["os_type"],
            c["sku_name"] or c["sku"], c["sku_family"], c["capacity"], c["num_sites"],
            _f(c["cpu_peak"]), _f(c["mem_peak"]),
            c["currency"], _money(c["cost"]), _pct(c["reserved_frac"]),
            _rate(c["eff_rate"]), c["pricing_basis"] or "n/a", _disc(c["discount_factor"]),
            c["pv3_target"], _rate(c["pv3_price"]),
            _money(c["pv3_baseline_mo"]), _money(c["pv3_target_mo"]),
            _money(c["pv3_saving_mo"]), c["pv3_impact"] or "n/a", _f(c["pv3_saving_pct"]),
            _f(c["pv3_proj_mem"]),
            _f(c["zone_redundant"]), _f(c["vnet_integrated"]), c["plan_resource_id"],
        ])
        save = c["pv3_saving_mo"]
        fill = (PatternFill("solid", fgColor=_GREEN) if save and save > 0 else
                PatternFill("solid", fgColor=_AMBER) if save is not None else
                PatternFill("solid", fgColor=_GREY))
        _row_fill(ws, ws.max_row, fill)

    _widths(ws, [26, 22, 30, 16, 9, 12, 8, 9, 7, 14, 14, 9, 16, 13,
                 16, 30, 16, 12, 16, 18, 18, 20, 20, 9, 16, 14, 14, 70])
    ws.freeze_panes = "A2"
    if ws.max_row > 1:
        ws.auto_filter.ref = ws.dimensions


def _build_pv4_sheet(wb, candidates) -> None:
    ws = wb.create_sheet("Pv4 (Advanced)")
    note = ("ADVANCED — architectural review required. Premium v4 is NOT GA in every region, "
            "availability-zone support is region-limited, outbound IPs are DYNAMIC (no stable set — "
            "breaks downstream IP allow-lists), and Windows containers are unsupported. Region "
            "availability below is live from the API; deployment-unit (scale-stamp) support is "
            "validated by Azure only at migration time. Do not migrate to Pv4 without confirming "
            "these against each workload. See the Methodology sheet.")
    ws.append([note])
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=21)
    ws["A1"].font = Font(bold=True, color="9C2A00")
    ws["A1"].fill = PatternFill("solid", fgColor=_AMBER)
    ws["A1"].alignment = Alignment(wrap_text=True, vertical="center")
    ws.row_dimensions[1].height = 70

    cols = [
        "Subscription Name", "Resource Group", "Plan Name", "Location", "OS Type",
        "Win Container", "Current SKU", "Instances", "Currency",
        "Current Eff. Rate (/hr)", "→ Pv4 Target",
        "Pv4 Region Avail (API)", "Pv4 in Catalog", "Pv4 AZ Region (docs)",
        "Pv4 Eff. Rate (/hr)", "Pv4 vs Pv3 (/hr)", "Est. Saving vs Current (/mo)", "Saving %",
        "Pv4 Eligible", "Blockers", "Plan Resource ID",
    ]
    ws.append(cols)
    for cell in ws[2]:
        cell.font = Font(bold=True, color="FFFFFF", size=11)
        cell.fill = PatternFill("solid", fgColor=_BLUE)
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    ws.row_dimensions[2].height = 30

    legacy = [c for c in candidates if c["is_legacy"]]
    legacy.sort(key=lambda x: (not x["pv4_eligible"],
                               -(x["pv4_saving_mo"] or -1e18), x["sub_name"], x["plan_name"]))
    for c in legacy:
        region = _arm_region(c["location"])
        ws.append([
            c["sub_name"], c["resource_group"], c["plan_name"], c["location"], c["os_type"],
            _f(c["win_container"]), c["sku_name"] or c["sku"], c["capacity"], c["currency"],
            _rate(c["eff_rate"]), c["pv4_target"],
            _f(c["pv4_region_ok"]), _f(c["pv4_retail"] is not None),
            _f(region in PV4_AZ_REGIONS),
            _rate(c["pv4_price"]), _rate(c["pv4_vs_pv3_hr"]),
            _money(c["pv4_saving_mo"]), _f(c["pv4_saving_pct"]),
            _f(c["pv4_eligible"]), c["pv4_blocked"] or "—", c["plan_resource_id"],
        ])
        fill = (PatternFill("solid", fgColor=_GREEN) if c["pv4_eligible"]
                else PatternFill("solid", fgColor=_RED))
        _row_fill(ws, ws.max_row, fill)

    _widths(ws, [26, 22, 30, 16, 9, 12, 12, 9, 9, 16, 12, 16, 13, 16,
                 16, 14, 18, 9, 12, 34, 70])
    ws.freeze_panes = "A3"


def _build_plan_data_sheet(wb, candidates, period_label) -> None:
    ws = wb.create_sheet("Plan Data (All)")
    cols = [
        "Subscription Name", "Subscription ID", "Resource Group", "Plan Name", "Location",
        "OS Type", "Kind", "Windows Container",
        "SKU Name", "SKU Tier", "SKU Size", "Instances", "Apps",
        "Zone Redundant", "VNet Integrated", "SKU Family",
        "Modernisation Candidate", "Pv3 Target", "Est. Pv3 Δ (/mo, − = costs more)",
        f"CPU Peak % ({period_label})", f"Memory Peak % ({period_label})",
        f"Billed Cost ({period_label})", "Currency",
        "Current Eff. Rate (/hr)", "Pricing Basis",
        "Pv4 Region Supported", "Pv4 AZ Region Supported", "Plan Resource ID",
    ]
    ws.append(cols)
    _header(ws)

    no_fill = PatternFill(fill_type=None)
    for c in sorted(candidates, key=lambda x: (x["sub_name"], x["plan_name"])):
        ws.append([
            c["sub_name"], c["sub_id"], c["resource_group"], c["plan_name"], c["location"],
            c["os_type"], c["kind"], _f(c["win_container"]),
            c["sku_name"] or c["sku"], c["sku_tier"], c["sku_size"], c["capacity"], c["num_sites"],
            _f(c["zone_redundant"]), _f(c["vnet_integrated"]), c["sku_family"],
            _f(c["is_legacy"]), c["pv3_target"] or "—", _money(c["pv3_saving_mo"]),
            _f(c["cpu_peak"]), _f(c["mem_peak"]),
            _money(c["cost"]), c["currency"],
            _rate(c["current_price"]), c["pricing_basis"] or "n/a",
            _f(c["pv4_region_ok"]), _f(c["pv4_az_ok"]), c["plan_resource_id"],
        ])
        fill = PatternFill("solid", fgColor=_GREEN) if c["is_legacy"] else no_fill
        _row_fill(ws, ws.max_row, fill)

    _widths(ws, [26, 38, 22, 30, 16, 10, 16, 16, 12, 14, 10, 10, 8, 14, 14, 12,
                 16, 12, 16, 16, 16, 14, 10, 18, 28, 18, 18, 70])
    ws.freeze_panes = "A2"
    if ws.max_row > 1:
        ws.auto_filter.ref = ws.dimensions


def _build_methodology_sheet(wb, period_label) -> None:
    ws = wb.create_sheet("Methodology")
    ws.append(["Methodology & Data Sources"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append([])

    lines = [
        ("Principle", "Every figure is fetched live from an Azure API. Nothing is assumed or "
                      "hard-coded except fixed SKU hardware specs and the Pv4 AZ-region list "
                      "(both noted below), because Microsoft exposes no live API for them."),
        ("", ""),
        ("DATA SOURCES (all live)", ""),
        ("Plan inventory", "az appservice plan list  — per subscription"),
        ("Utilisation", "az monitor metrics list — CpuPercentage & MemoryPercentage, hourly "
                        "Maximum aggregation, window: " + period_label),
        ("Billed cost + usage", "Microsoft.CostManagement query (az rest), ActualCost, grouped by "
                          "ResourceId + PricingModel — returns Cost, UsageQuantity (instance-hours) and "
                          "Currency, so we read each plan's real rate and split on-demand from reserved."),
        ("Retail pricing", "Azure Retail Prices API (prices.azure.com) — Consumption/PAYG list, OS-aware, "
                          "fetched IN THE BILLING CURRENCY; used for the discount factor and to price "
                          "target SKUs. Reservations excluded."),
        ("Pv4 region availability", "az appservice list-locations --sku P1V4 — live, per region"),
        ("VNet integration", "az webapp list — virtualNetworkSubnetId per app"),
        ("", ""),
        ("RECOMMENDATION MODEL", ""),
        ("Legacy scope", "Standard (S1/S2/S3) and Premium v2 (P1V2/P2V2/P3V2). Isolated/ASE is "
                        "out of scope — its migration is an environment rebuild, not a SKU swap."),
        ("Core-equivalent target", "S1/P1V2→P0V3 · S2/P2V2→P1V3 · S3/P3V2→P2V3 (Pv4 mirrors the same "
                        "P0/P1/P2 sizes). Same vCPU count, so the migration alone never under-provisions."),
        ("Post-upgrade right-sizing", "Deliberately NOT done here. After migrating, run "
                        "overprovisioned.py + rightsizer.py — e.g. S2→P1V3 may then right-size to P0V3. "
                        "A higher 'Projected Mem %' simply reflects the larger RAM denominator and is expected."),
        ("", ""),
        ("SAVINGS BASIS (client effective rates)", ""),
        ("Effective rate", "Each plan's REAL unit price = on-demand cost ÷ on-demand hours, from Cost "
                        "Management, in the billing currency, net of MCA/CSP/EA discounts. Reserved "
                        "hours are excluded so it reflects what a freshly-migrated plan would pay."),
        ("Discount factor", "effective rate ÷ list retail (same SKU/OS/region/currency), applied to the "
                        "target SKU's list retail to price it at the client's negotiated level. For plain "
                        "pay-as-you-go the factor ≈ 1, so it collapses to a list comparison — the method "
                        "is generic across MCA / CSP / EA / PAYG."),
        ("Formula", f"(current effective rate − target effective rate) × instances × {HOURS_PER_MONTH} "
                        "hrs/month, in the billing currency."),
        ("One assumption", "The negotiated discount % is similar between the current and target SKU "
                        "(exact for PAYG). 'Pricing Basis' per plan shows whether the rate came from real "
                        "on-demand billing, the tenant-average discount (fully-reserved plans), or plain list."),
        ("Reservations", "Excluded from the effective rate by design. 'Reserved % (now)' flags how much of "
                        "the current plan is reservation-covered; any reservation must be re-purchased on "
                        "the new SKU to keep that discount."),
        ("Currency", "All money is in each subscription's billing currency (from Cost Management). The "
                        "Summary nets per currency and never sums across currencies."),
        ("Standard ≠ always cheaper", "Pv3's smallest SKU (P0v3) is 4 GB RAM — bigger than S1 (1.75 GB). "
                        "So Windows Standard → Pv3 is a HARDWARE REFRESH that costs MORE; there is no smaller "
                        "Pv3 to land on. Linux Standard → Pv3 usually still saves. Premium v2 → Pv3 saves on "
                        "both OS. Direction is shown per plan in 'Cost Impact'."),
        (f"{HOURS_PER_MONTH} hrs/month", "Azure standard (8760 / 12), as used by Microsoft's pricing calculator."),
        ("", ""),
        ("PREMIUM v4 — WHY SEPARATE", ""),
        ("Region availability", "Confirmed live (list-locations). 'Pv4 in Catalog' double-checks the exact "
                        "target SKU is priced in-region; if absent the target is treated as blocked."),
        ("Availability zones", "Region list per Azure docs (verified 2026-06) — no live per-SKU AZ API exists. "
                        "Informational only."),
        ("Outbound IPs", "Pv4 uses DYNAMIC outbound IPs (no stable set). Verify no downstream firewall / "
                        "partner IP allow-list depends on the current stable outbound IPs before migrating."),
        ("Windows containers", "Unsupported on Pv4 — hard blocker (flagged per plan)."),
        ("Deployment unit", "Even where a region supports Pv4, the specific scale-stamp is validated by "
                        "Azure only at migration time; there is no reliable read-only pre-flight API."),
        ("Pricing caveat", "Pv4 PAYG is region-dependent vs Pv3 — cheaper in some regions, dearer in others "
                        "('Pv4 vs Pv3 ($/hr)' column). Guaranteed Pv4 savings generally require reservations."),
        ("", ""),
        ("SKU SPECS", "vCPU/RAM per SKU are fixed Azure-published values (identical to rightsizer.py), "
                        "used only to project the post-upgrade memory reading. verified: 2026-06."),
    ]
    for k, v in lines:
        ws.append([k, v])
        if k and not v:
            ws[f"A{ws.max_row}"].font = Font(bold=True, size=11, color=_BLUE)
        elif k:
            ws[f"A{ws.max_row}"].font = Font(bold=True)
            ws[f"B{ws.max_row}"].alignment = Alignment(wrap_text=True, vertical="top")
    _widths(ws, [26, 112])


def build_excel(candidates: list[dict], sub_summaries: list[dict],
                account: dict, period_label: str, output_path: str) -> None:
    wb = openpyxl.Workbook()
    _build_summary(wb, candidates, sub_summaries, account, period_label)
    _build_pv3_sheet(wb, candidates, period_label)
    _build_pv4_sheet(wb, candidates)
    _build_plan_data_sheet(wb, candidates, period_label)
    _build_methodology_sheet(wb, period_label)
    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Analyse App Service Plan modernisation (Standard/Pv2 → Pv3 stable, Pv4 advanced)."
    )
    p.add_argument("--test", action="store_true",
                   help="Run on the single richest subscription only.")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID.")
    p.add_argument("--current-month", action="store_true",
                   help="Use current month-to-date instead of last full calendar month.")
    p.add_argument("--output", default=None,
                   help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir for a client session (e.g. ~/.eptura).")
    return p.parse_args()


def select_subscriptions(args: argparse.Namespace, subs: list[dict]) -> list[dict]:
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

    subs = get_subscriptions()
    if not subs:
        print("No enabled subscriptions found.")
        sys.exit(1)
    LOG.log(f"Found {len(subs)} enabled subscription(s).")
    subs = select_subscriptions(args, subs)
    single = args.test or args.sub is not None

    # ── Phase 0: Pv4 region list ─────────────────────────────────────────────
    pv4_regions = get_pv4_supported_regions()

    # ── Phase 1: Discovery ───────────────────────────────────────────────────
    LOG.log(f"\n=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates:    list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s): s for s in subs}
        for fut in as_completed(futs):
            try:
                res = fut.result()
                sub_summaries.append(res)
                candidates.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{futs[fut]['name']}]: {exc}")
    LOG.log(f"Phase 1 done — {len(candidates)} dedicated plan(s) found.")

    if not candidates:
        LOG.log("No dedicated plans found — nothing to analyse.")
        return

    # ── Phase 2: Metrics ─────────────────────────────────────────────────────
    LOG.log(f"\n=== Phase 2: Metrics — {len(candidates)} plan(s) ({MAX_METRIC_WORKERS} parallel) ===")
    done = [0]
    dlock = threading.Lock()

    def fetch_metrics(c: dict) -> None:
        peaks = get_plan_peaks(c["plan_resource_id"], c["sub_id"], m_start, m_end)
        c["cpu_peak"] = peaks["CpuPercentage"]
        c["mem_peak"] = peaks["MemoryPercentage"]
        with dlock:
            done[0] += 1
            if done[0] % 50 == 0 or done[0] == len(candidates):
                LOG.log(f"  measured {done[0]}/{len(candidates)}")

    with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
        futs = {ex.submit(fetch_metrics, c): c for c in candidates}
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR metrics {futs[fut]['plan_name']}: {exc}")
    LOG.log("Phase 2 done.")

    # ── Phase 3: Cost ────────────────────────────────────────────────────────
    unique_subs = sorted({c["sub_id"] for c in candidates})
    LOG.log(f"\n=== Phase 3: Cost — 1 grouped call × {len(unique_subs)} sub(s) ===")
    cost_maps: dict[str, dict] = {}
    clock = threading.Lock()

    def fetch_cost(sid: str) -> None:
        cmap = get_sub_cost_map(sid, cm_start, cm_end)
        with clock:
            cost_maps[sid] = cmap

    with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
        futs = {ex.submit(fetch_cost, sid): sid for sid in unique_subs}
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR cost {futs[fut][:8]}: {exc}")

    # Per-sub dominant billing currency (for plans with no billed line of their own).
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
    LOG.log("Phase 3 done.")

    # ── Phase 4: Retail prices (OS-aware, in each billing currency) ───────────
    def _pcur(c: dict) -> str:
        return c["currency"] if c["currency"] not in (None, "N/A") else "USD"

    combos = sorted({(c["location"], _pcur(c)) for c in candidates if c["location"]})
    currencies = sorted({cc for _, cc in combos})
    LOG.log(f"\n=== Phase 4: Retail prices — {len(combos)} region×currency combo(s) "
            f"[{', '.join(currencies)}] ===")
    for region, cc in combos:
        pm = fetch_region_prices(region, cc)
        LOG.log(f"  [{region}/{cc}] Win:{len(pm['Windows'])} Linux:{len(pm['Linux'])} SKU price(s)")
    LOG.log("Phase 4 done.")

    # ── Phase 5: Compatibility flags + VNet ──────────────────────────────────
    LOG.log("\n=== Phase 5: Compatibility checks ===")
    for c in candidates:
        region = _arm_region(c["location"])
        c["pv4_region_ok"] = (region in pv4_regions) if pv4_regions else None
        c["pv4_az_ok"]     = region in PV4_AZ_REGIONS

    LOG.log(f"  Checking VNet integration across {len(unique_subs)} subscription(s) …")
    vnet_maps: dict[str, set[str]] = {}
    vlock = threading.Lock()

    def fetch_vnet(sid: str) -> None:
        ids = get_vnet_plan_ids(sid)
        with vlock:
            vnet_maps[sid] = ids

    with ThreadPoolExecutor(max_workers=MAX_SUB_WORKERS) as ex:
        futs = {ex.submit(fetch_vnet, sid): sid for sid in unique_subs}
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception as exc:
                LOG.log(f"  ERROR vnet {futs[fut][:8]}: {exc}")

    for c in candidates:
        vnet_ids = vnet_maps.get(c["sub_id"], set())
        c["vnet_integrated"] = c["plan_resource_id"].lower() in vnet_ids
    LOG.log("Phase 5 done.")

    # ── Phase 6: Modernisation recommendations ───────────────────────────────
    LOG.log("\n=== Phase 6: Modernisation recommendations ===")
    # Tenant-median discount factor per currency (on-demand rate ÷ list retail),
    # the fallback used only for fully-reserved / un-billed plans.
    _factors: dict[str, list[float]] = defaultdict(list)
    for c in candidates:
        if c["od_rate"]:
            bsku = c.get("billed_sku") or ""
            if bsku and bsku != _norm(c["sku_name"]):
                continue   # resized since billing — would skew the median
            rt = _price_of(c["location"], _pcur(c), c["os_type"], _norm(c["sku_name"]))
            if rt and rt > 0:
                _factors[_pcur(c)].append(c["od_rate"] / rt)
    avg_discount = {cur: round(statistics.median(v), 4) for cur, v in _factors.items() if v}
    if avg_discount:
        LOG.log("  Tenant median effective vs retail: "
                + ", ".join(f"{k} {v*100:.0f}% of list ({(1-v)*100:.0f}% off)"
                            for k, v in sorted(avg_discount.items())))

    for c in candidates:
        compute_recommendation(c, avg_discount)

    legacy_n = sum(1 for c in candidates if c["is_legacy"])
    nets: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0])   # cur -> [save, cost]
    for c in candidates:
        if c["is_legacy"] and c["pv3_saving_mo"] is not None:
            cur = _pcur(c)
            if c["pv3_saving_mo"] > 0:
                nets[cur][0] += c["pv3_saving_mo"]
            elif c["pv3_saving_mo"] < 0:
                nets[cur][1] += c["pv3_saving_mo"]
    LOG.log(f"  {legacy_n} legacy plan(s).")
    for cur, (s, co) in sorted(nets.items()):
        LOG.log(f"    [{cur}] savings +{s:,.2f}/mo, HW-refresh {co:,.2f}/mo, "
                f"NET {s + co:,.2f}/mo (~{(s + co) * 12:,.0f}/yr)")
    LOG.log("Phase 6 done.")

    # ── Output ────────────────────────────────────────────────────────────────
    tenant = (account.get("tenantId") or "tenant")[:8]
    ts     = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag    = "TEST_" if single else ""
    client = (os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".")
              or tenant) if _AZURE_CONFIG_DIR else tenant
    out = args.output or f"appservice_modernization_{tag}{client}_{ts}.xlsx"
    build_excel(candidates, sub_summaries, account, period_label, out)

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Plans analysed       : {len(candidates)}")
    LOG.log(f"Legacy (modernise)   : {legacy_n}")
    for cur, (s, co) in sorted(nets.items()):
        LOG.log(f"Pv3 NET [{cur}]        : {s + co:,.2f}/mo  "
                f"(savings +{s:,.0f}, refresh {co:,.0f}; ~{(s + co) * 12:,.0f}/yr)")
    LOG.log(f"Pricing basis        : client effective rates from billing, {HOURS_PER_MONTH} hrs/mo")
    LOG.log(f"Output               : {out}")


if __name__ == "__main__":
    main()
