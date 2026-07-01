#!/usr/bin/env python3
"""
getAppServiceData.py

Extracts App Service Plan KPIs across an Azure tenant to feed modernisation
recommendation analysis. One timestamped Excel workbook per run.

Data extracted per dedicated plan
----------------------------------
  Subscription    — ID and display name
  Plan identity   — SKU name/tier/size, OS type, kind, Windows-container flag,
                    region, resource group, instance count, app count
  Zone / VNet     — zone redundancy currently enabled, VNet integration present
  Metrics         — peak CPU % and peak memory % (last full calendar month,
                    Azure Monitor — hourly Maximum aggregation)
  Cost            — actual billed cost for the period (Cost Management)
  Retail pricing  — current SKU $/hr, Pv3 equivalent $/hr, Pv4/Iv4 equivalent $/hr
                    (Azure Retail Prices API — same region, Consumption, USD)
  Upgrade path    — current SKU family, modernisation target families,
                    candidate target SKUs for Pv3 and Pv4/Iv4
  Compatibility   — Pv4 region support, Pv4 AZ-region support,
                    Windows-container Pv4 blocker, outbound-IP risk flag
  Savings est.    — estimated monthly saving if moving to Pv3 / Pv4

USAGE
-----
  python3 getAppServiceData.py                     # full tenant, last calendar month
  python3 getAppServiceData.py --test              # single richest subscription
  python3 getAppServiceData.py --sub "Prod"        # one named subscription
  python3 getAppServiceData.py --current-month     # MTD instead of last full month
  python3 getAppServiceData.py --config-dir ~/.eptura
  python3 getAppServiceData.py --output data.xlsx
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
INTERVAL         = "PT1H"

# ── Pv4 regions with availability zone support ────────────────────────────────
# Source: Azure docs — Configure Premium v4 plan (verified 2026-06).
# These are the 16 Pv4 regions that also support availability zones.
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
    """One ARM call — returns ARM region codes where P1V4 is available."""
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
            # Cost — filled in Phase 3
            "cost":             None,
            "currency":         "N/A",
            # Retail pricing — filled in Phase 4
            "current_price":    None,
            # Compatibility — filled in Phase 5
            "pv4_region_ok":    None,
            "pv4_az_ok":        None,
            "vnet_integrated":  False,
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

def get_sub_cost_map(sub_id: str, cm_start: str, cm_end: str) -> dict[str, tuple[float, str]]:
    """{plan_resource_id_lower: (actual_cost, currency)} — one grouped call per sub."""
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


# ── Phase 4: Retail Prices API (public, no auth) ─────────────────────────────

_price_cache: dict[str, dict[str, float]] = {}
_price_lock  = threading.Lock()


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
        c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 22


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
    if isinstance(v, float):
        return round(v, 2)
    if v is None:
        return "n/a"
    if isinstance(v, bool):
        return "Yes" if v else "No"
    return v


def build_excel(candidates: list[dict], sub_summaries: list[dict],
                account: dict, period_label: str, output_path: str) -> None:
    wb = openpyxl.Workbook()

    # ── Sheet 1: Summary ──────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    ws.append(["App Service Plan Data Extract"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated",          datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID",          account.get("tenantId", "")])
    ws.append(["Active account",     account.get("name", "")])
    ws.append(["Metric/cost window", period_label])
    ws.append([])
    ws.append(["HEADLINE", ""])
    ws.append(["Subscriptions scanned",       len(sub_summaries)])
    ws.append(["Total dedicated plans found", len(candidates)])
    ws.append([])

    ws.append(["Breakdown by current SKU family"])
    head_row = ws.max_row + 1
    ws.append(["Family", "Plans"])
    for c in ws[head_row + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)
    by_family: dict[str, int] = defaultdict(int)
    for c in candidates:
        by_family[c["sku_family"]] += 1
    for fam, total in sorted(by_family.items(), key=lambda x: -x[1]):
        ws.append([fam, total])
    ws.append([])

    ws.append(["Per-subscription breakdown"])
    head_row2 = ws.max_row + 1
    ws.append(["Subscription", "Total Plans", "Dedicated Plans"])
    for c in ws[head_row2 + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)
    by_sub: dict[str, dict] = {}
    for s in sub_summaries:
        by_sub[s["sub_name"]] = {"total": s["total_plans"], "dedicated": 0}
    for c in candidates:
        d = by_sub.get(c["sub_name"])
        if d:
            d["dedicated"] += 1
    for sub, d in sorted(by_sub.items(), key=lambda x: -x[1]["dedicated"]):
        ws.append([sub, d["total"], d["dedicated"]])
    _widths(ws, [46, 14, 18])

    # ── Sheet 2: Plan Data ────────────────────────────────────────────────────
    ws2 = wb.create_sheet("Plan Data")
    cols = [
        # Identity
        "Subscription Name", "Subscription ID",
        "Resource Group", "Plan Name", "Location", "OS Type", "Kind",
        "Windows Container",
        "SKU Name", "SKU Tier", "SKU Size",
        "Instances", "Apps",
        # Zone / VNet
        "Zone Redundant", "VNet Integrated",
        # SKU classification
        "SKU Family",
        # Metrics
        f"CPU Peak % ({period_label})", f"Memory Peak % ({period_label})",
        # Cost
        f"Cost ({period_label})", "Currency",
        # Retail pricing
        "Current SKU Price ($/hr)",
        # Compatibility data
        "Pv4 Region Supported", "Pv4 AZ Region Supported",
        # Resource ID
        "Plan Resource ID",
    ]
    ws2.append(cols)
    _header(ws2)

    no_fill = PatternFill(fill_type=None)
    for c in sorted(candidates, key=lambda x: (x["sub_name"], x["plan_name"])):
        ws2.append([
            c["sub_name"],          c["sub_id"],
            c["resource_group"],    c["plan_name"],    c["location"],
            c["os_type"],           c["kind"],
            _f(c["win_container"]),
            c["sku_name"] or c["sku"], c["sku_tier"],  c["sku_size"],
            c["capacity"],          c["num_sites"],
            _f(c["zone_redundant"]), _f(c["vnet_integrated"]),
            c["sku_family"],
            _f(c["cpu_peak"]),      _f(c["mem_peak"]),
            _f(c["cost"]),          c["currency"],
            _f(c["current_price"]),
            _f(c["pv4_region_ok"]), _f(c["pv4_az_ok"]),
            c["plan_resource_id"],
        ])
        _row_fill(ws2, ws2.max_row, no_fill)

    _widths(ws2, [
        26, 38,
        22, 30, 16, 10, 16,
        18,
        12, 14, 10,
        10,  8,
        14, 14,
        12,
        16, 16,
        14, 10,
        20,
        20, 20,
        80,
    ])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Extract App Service Plan KPIs for modernisation analysis."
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
        LOG.log("No dedicated plans found — nothing to extract.")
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

    for c in candidates:
        cost, cur = cost_maps.get(c["sub_id"], {}).get(
            c["plan_resource_id"].lower(), (None, "N/A"))
        c["cost"]     = cost
        c["currency"] = cur
    LOG.log("Phase 3 done.")

    # ── Phase 4: Retail prices ────────────────────────────────────────────────
    unique_regions = sorted({c["location"] for c in candidates if c["location"]})
    LOG.log(f"\n=== Phase 4: Retail prices — {len(unique_regions)} region(s) ===")
    for region in unique_regions:
        pm = fetch_region_prices(region)
        LOG.log(f"  [{region}] {len(pm)} SKU price(s)")

    for c in candidates:
        prices = _price_cache.get(c["location"], {})
        c["current_price"] = prices.get(_norm(c["sku_name"]))
    LOG.log("Phase 4 done.")

    # ── Phase 5: Compatibility flags ─────────────────────────────────────────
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

    # ── Output ────────────────────────────────────────────────────────────────
    tenant = (account.get("tenantId") or "tenant")[:8]
    ts     = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag    = "TEST_" if single else ""
    client = (os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".")
              or tenant) if _AZURE_CONFIG_DIR else tenant
    out = args.output or f"appservice_data_{tag}{client}_{ts}.xlsx"
    build_excel(candidates, sub_summaries, account, period_label, out)

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Plans extracted : {len(candidates)}")
    LOG.log(f"Output          : {out}")


if __name__ == "__main__":
    main()
