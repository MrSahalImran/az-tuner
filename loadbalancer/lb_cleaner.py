#!/usr/bin/env python3
"""
lb_cleaner.py

Finds Azure LOAD BALANCERS and APPLICATION GATEWAYS that are idle / orphaned
across a tenant, recommends what is safe to delete, and reports the ACTUAL billed
cost (from Cost Management) so you know which recommendations actually save money.

This is the network-LB sibling of cleaner.py (which does App Service Plans). It
re-uses the same plumbing: per-client AZURE_CONFIG_DIR isolation, throttle-retry
az wrapper, token-bucket Cost Management limiter, parallel discovery, Excel out.

WHY THE TWO RESOURCE TYPES BILL DIFFERENTLY
-------------------------------------------
  Load Balancer (Microsoft.Network/loadBalancers)
      Standard SKU is billed PER CONFIGURED RULE. With ZERO rules it costs ~£0,
      so an orphaned LB is *clutter*, not spend. The money is a Standard LB that
      HAS rules (billing) but carries NO traffic. Basic SKU LB is free and does
      not emit traffic metrics.
  Application Gateway (Microsoft.Network/applicationGateways)
      Bills an hourly gateway + capacity-unit charge REGARDLESS of traffic. An
      idle App Gateway is real, ongoing spend — so idle detection here = savings.

CLASSIFICATION (the pointers)
-----------------------------
  Load Balancer
    ORPHANED        no load-balancing + no inbound-NAT + no outbound rules
                    -> structurally cannot pass traffic. (clutter, ~£0)
    NO_BACKENDS     has rules but every backend pool is empty (no NIC/IP/VMSS)
    IDLE_NO_TRAFFIC has rules + backends, but ByteCount = PacketCount = SYNCount
                    = 0 over the lookback window  (Standard SKU only)
    ACTIVE          carrying traffic -> not reported
  Application Gateway
    ORPHANED        no request-routing rules configured
    NO_BACKENDS     has rules but every backend pool is empty (no IP/FQDN/NIC)
    IDLE_NO_TRAFFIC has rules + backends, but TotalRequests == 0 over the lookback
    ACTIVE          carrying requests -> not reported

SAFETY VETOES (so we never recommend deleting a working / protected LB)
-----------------------------------------------------------------------
  Any of these downgrades a candidate to KEEP/INVESTIGATE (never auto-delete):
    * Backend references a Virtual Machine Scale Set (deleting breaks VMSS net).
    * A resource lock (CanNotDelete / ReadOnly) exists.
    * Protective tag: do-not-delete / dnd / keep / preserve / dr / standby /
      failover / disaster.
    * IaC-managed tag: terraform / bicep / pulumi / managed-by / iac.
  Plus: the traffic lookback defaults to 90 days (survives monthly / seasonal /
  agent cycles) and a no-traffic finding is only trusted if the metric call
  actually succeeded.

USAGE
-----
  AZURE_CONFIG_DIR=~/.eptura az login        # isolated client session (optional)
  python3 lb_cleaner.py --config-dir ~/.eptura            # full tenant scan
  python3 lb_cleaner.py --config-dir ~/.eptura --test     # richest sub only
  python3 lb_cleaner.py --config-dir ~/.eptura --sub UK_Hybrid_Production
  python3 lb_cleaner.py --lb-only            # load balancers only
  python3 lb_cleaner.py --appgw-only         # application gateways only
  python3 lb_cleaner.py --lookback-days 90 --days 30      # windows (defaults)

RATE LIMITS HONOURED
--------------------
  Cost Management : 20 calls/min/tenant · 4 calls/min/subscription
  ARM / Monitor   : throttle-retry with exponential backoff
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
MAX_SUB_WORKERS    = 8    # parallel subscription discovery (ARM reads)
MAX_METRIC_WORKERS = 8    # parallel Azure Monitor metric reads
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM      = 20   # 20 calls/min across whole tenant (Azure hard limit)
CM_SUB_RPM         = 4    # 4 calls/min per subscription (Azure hard limit)
MAX_RETRIES        = 6
RETRY_BASE_SEC     = 15.0

METRIC_RETENTION_DAYS = 90   # platform metrics retention ceiling for P1D rollups

# Tags that mean "leave it alone" (hard veto) and "managed by code" (hard veto).
PROTECT_TAG_TOKENS = {
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover",
}
IAC_TAG_TOKENS = {"terraform", "bicep", "pulumi", "iac", "managed-by", "managedby", "arm-template"}
# Tags that are informational only (noted, but do not block a recommendation).
NOTE_TAG_KEYS = {"owner", "team", "costcenter", "cost-center", "env", "environment"}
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


def az(args: list[str], subscription_id: str | None = None,
       is_cm: bool = False, quiet: bool = False) -> Any:
    """Run az with backoff retry on throttling. is_cm=True honours CM rate limiters."""
    if is_cm:
        _cm_global_limiter.acquire()
        if subscription_id:
            _sub_cm_limiter(subscription_id).acquire()

    for attempt in range(MAX_RETRIES):
        result, stderr = _run_az(args, subscription_id)
        throttled, retry_after = _is_throttled(stderr, result)
        if not throttled:
            if result is None and stderr and not quiet:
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
        print("       …then run this script with: --config-dir ~/.eptura")
        if stderr:
            print(f"       ({stderr[:160]})")
        sys.exit(1)
    return account


# All states that still incur charges / run resources. "Disabled" subscriptions
# stop billing new charges; everything else is an active, billing subscription.
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}


def get_subscriptions(include_disabled: bool) -> list[dict]:
    result = az(["account", "list", "--all"]) or []
    if include_disabled:
        return result
    return [s for s in result if s.get("state") in ACTIVE_SUB_STATES]


# ── Formatting helpers ─────────────────────────────────────────────────────────

def human_bytes(n: float) -> str:
    if n is None:
        return "n/a"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if abs(n) < 1024.0:
            return f"{n:.1f} {unit}" if unit != "B" else f"{n:.0f} B"
        n /= 1024.0
    return f"{n:.1f} EB"


def tags_of(resource: dict) -> dict[str, str]:
    return {str(k).lower(): str(v).lower() for k, v in (resource.get("tags") or {}).items()}


def tag_vetoes(resource: dict) -> tuple[list[str], list[str]]:
    """Return (hard_veto_reasons, info_notes) derived from a resource's tags."""
    tags = tags_of(resource)
    blob = " ".join(f"{k}={v}" for k, v in tags.items())
    vetoes: list[str] = []
    notes: list[str] = []
    if any(tok in blob for tok in PROTECT_TAG_TOKENS):
        hit = next(tok for tok in PROTECT_TAG_TOKENS if tok in blob)
        vetoes.append(f"protective tag (~{hit})")
    if any(tok in blob for tok in IAC_TAG_TOKENS):
        hit = next(tok for tok in IAC_TAG_TOKENS if tok in blob)
        vetoes.append(f"IaC-managed (~{hit})")
    for k in NOTE_TAG_KEYS:
        if k in tags:
            notes.append(f"{k}={tags[k]}")
    return vetoes, notes


# ── Azure Monitor metrics ───────────────────────────────────────────────────—

def get_metric_totals(resource_id: str, metrics: list[str],
                      start_iso: str, end_iso: str) -> tuple[dict[str, float], bool]:
    """
    Sum each metric over the window. Returns ({metric: total}, success).
    success=False means the call failed (cannot conclude 'idle' from a failed read).
    """
    result = az([
        "monitor", "metrics", "list",
        "--resource", resource_id,
        "--metric", *metrics,
        "--aggregation", "Total",
        "--start-time", start_iso,
        "--end-time", end_iso,
        "--interval", "P1D",
    ], quiet=True)
    totals = {m: 0.0 for m in metrics}
    if not result:
        return totals, False
    for v in result.get("value", []):
        mname = (v.get("name") or {}).get("value") or ""
        s = 0.0
        for ts in v.get("timeseries", []):
            for d in ts.get("data", []):
                t = d.get("total")
                if t:
                    s += float(t)
        if mname in totals:
            totals[mname] = s
    return totals, True


def get_locks(resource_id: str) -> tuple[list[str], bool]:
    """Return (lock_names, success). Best-effort; needs read on Authorization/locks."""
    result = az([
        "rest", "--method", "get",
        "--url", (f"https://management.azure.com{resource_id}"
                  "/providers/Microsoft.Authorization/locks?api-version=2016-09-01"),
    ], quiet=True)
    if result is None:
        return [], False
    names = [l.get("name", "lock") for l in (result.get("value") or [])]
    return names, True


# ── Cost Management ───────────────────────────────────────────────────────────

NETWORK_LB_TYPES = [
    "Microsoft.Network/loadBalancers", "microsoft.network/loadbalancers",
    "Microsoft.Network/applicationGateways", "microsoft.network/applicationgateways",
]


def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """
    ONE Cost Management call returns the actual billed cost of EVERY load balancer
    and application gateway in the subscription, grouped by ResourceId.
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
                    "values": NETWORK_LB_TYPES,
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
        if rid in out:
            out[rid] = (round(out[rid][0] + cost, 4), cur)
        else:
            out[rid] = (cost, cur)
    return out


# ── Resource parsing ────────────────────────────────────────────────────────—

def _vmss_referenced(pools: list[dict]) -> bool:
    for pool in pools or []:
        for bic in pool.get("backendIPConfigurations") or []:
            if "/virtualmachinescalesets/" in (bic.get("id") or "").lower():
                return True
    return False


def vmss_targeted_pool_ids(sub_id: str) -> set[str]:
    """Backend-pool IDs (lowercased) that ANY VM Scale Set in the subscription is
    *configured* to use. Unlike _vmss_referenced (which only sees live instances
    currently registered in the pool), this reads the scale set network profile —
    so a VMSS scaled to 0 still flags its LB and the LB is not mistaken for
    orphaned/deletable."""
    targets: set[str] = set()
    for v in az(["vmss", "list"], subscription_id=sub_id) or []:
        nics = (((v.get("virtualMachineProfile") or {}).get("networkProfile") or {})
                .get("networkInterfaceConfigurations") or [])
        for nic in nics:
            for ipc in nic.get("ipConfigurations") or []:
                for bp in ipc.get("loadBalancerBackendAddressPools") or []:
                    bid = bp.get("id")
                    if bid:
                        targets.add(bid.lower())
    return targets


def parse_lb(lb: dict, sub: dict) -> dict:
    sku       = lb.get("sku") or {}
    sku_name  = (sku.get("name") or "Unknown")
    is_basic  = sku_name.lower() == "basic"
    pools     = lb.get("backendAddressPools") or []
    members   = 0
    for pool in pools:
        members += len(pool.get("backendIPConfigurations") or [])
        members += len(pool.get("loadBalancerBackendAddresses") or [])
    fe = lb.get("frontendIPConfigurations") or []
    has_public = any(f.get("publicIPAddress") for f in fe)
    vetoes, notes = tag_vetoes(lb)
    if _vmss_referenced(pools):
        vetoes.append("backend references VMSS")
    return {
        "type":           "LoadBalancer",
        "sub_id":         sub["id"],
        "sub_name":       sub["name"],
        "resource_group": lb.get("resourceGroup") or "",
        "name":           lb.get("name") or "",
        "location":       lb.get("location") or "",
        "resource_id":    lb.get("id") or "",
        "sku":            sku_name,
        "is_basic":       is_basic,
        "exposure":       "Public" if has_public else "Internal",
        "rules":          len(lb.get("loadBalancingRules") or []),
        "nat_rules":      len(lb.get("inboundNatRules") or []),
        "outbound_rules": len(lb.get("outboundRules") or []),
        "backend_pools":  len(pools),
        "backend_members": members,
        "operational_state": "-",
        "is_v1":          False,
        "tags_veto":      vetoes,
        "tags_note":      notes,
    }


def parse_appgw(agw: dict, sub: dict) -> dict:
    sku       = agw.get("sku") or {}
    tier      = (sku.get("tier") or sku.get("name") or "Unknown")
    is_v1     = not tier.lower().endswith("_v2")
    pools     = agw.get("backendAddressPools") or []
    members   = 0
    for pool in pools:
        members += len(pool.get("backendAddresses") or [])
        members += len(pool.get("backendIPConfigurations") or [])
    vetoes, notes = tag_vetoes(agw)
    if _vmss_referenced(pools):
        vetoes.append("backend references VMSS")
    return {
        "type":           "ApplicationGateway",
        "sub_id":         sub["id"],
        "sub_name":       sub["name"],
        "resource_group": agw.get("resourceGroup") or "",
        "name":           agw.get("name") or "",
        "location":       agw.get("location") or "",
        "resource_id":    agw.get("id") or "",
        "sku":            tier,
        "is_basic":       False,
        "exposure":       "-",
        "rules":          len(agw.get("requestRoutingRules") or []),
        "nat_rules":      0,
        "outbound_rules": 0,
        "backend_pools":  len(pools),
        "backend_members": members,
        "operational_state": agw.get("operationalState") or "Unknown",
        "is_v1":          is_v1,
        "tags_veto":      vetoes,
        "tags_note":      notes,
    }


# ── Classification ─────────────────────────────────────────────────────────——

LB_METRICS   = ["ByteCount", "PacketCount", "SYNCount"]
AGW_METRICS  = ["TotalRequests"]


def classify_lb(c: dict, lookback: int) -> bool:
    """Fill category/confidence/recommendation/traffic. Return True if it should be reported."""
    traffic_known = c.get("metric_ok", False) and not c["is_basic"]
    traffic = None
    if traffic_known:
        m = c.get("metrics", {})
        traffic = (m.get("ByteCount", 0) + m.get("PacketCount", 0) + m.get("SYNCount", 0))
    c["traffic_known"] = traffic_known
    c["traffic_total"] = traffic
    c["traffic_display"] = (human_bytes(c.get("metrics", {}).get("ByteCount", 0))
                            if traffic_known else
                            ("Basic SKU — no metrics" if c["is_basic"] else "metric read failed"))

    if c["rules"] == 0 and c["nat_rules"] == 0 and c["outbound_rules"] == 0:
        c["category"]   = "ORPHANED"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE — no rules; cannot pass traffic (clutter)"
    elif c["backend_members"] == 0:
        c["category"]   = "NO_BACKENDS"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE/REVIEW — rules present but no backend targets"
    elif traffic_known and traffic == 0:
        c["category"]   = "IDLE_NO_TRAFFIC"
        c["confidence"] = "MEDIUM"
        c["recommendation"] = f"REVIEW — zero traffic in {lookback}d; confirm not DR/standby"
    else:
        c["category"]   = "ACTIVE"
        c["confidence"] = "-"
        c["recommendation"] = ""
        return False
    _apply_vetoes(c)
    return True


def classify_appgw(c: dict, lookback: int) -> bool:
    traffic_known = c.get("metric_ok", False)
    requests = c.get("metrics", {}).get("TotalRequests", 0) if traffic_known else None
    c["traffic_known"] = traffic_known
    c["traffic_total"] = requests
    c["traffic_display"] = (f"{int(requests):,} req" if traffic_known else "metric read failed")

    if c["rules"] == 0:
        c["category"]   = "ORPHANED"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE — no request-routing rules; cannot serve traffic"
    elif c["backend_members"] == 0:
        c["category"]   = "NO_BACKENDS"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE/REVIEW — rules present but no backend targets"
    elif traffic_known and requests == 0:
        c["category"]   = "IDLE_NO_TRAFFIC"
        c["confidence"] = "MEDIUM"
        c["recommendation"] = f"REVIEW — zero requests in {lookback}d; confirm not DR/standby"
    else:
        c["category"]   = "ACTIVE"
        c["confidence"] = "-"
        c["recommendation"] = ""
        return False

    _apply_vetoes(c)
    return True


def _apply_vetoes(c: dict) -> None:
    """Downgrade a delete-candidate when a safety signal applies. Two tiers:

      * Hard veto (resource lock / protective or IaC tag) -> KEEP_VETO (LOW):
        do not delete.
      * VMSS attachment -> REVIEW_VMSS (MEDIUM): a VM Scale Set targets this LB's
        backend pool (it may be scaled to 0, so the pool can look empty). Stay
        visible as a candidate, but flag REVIEW before delete — verify the scale
        set is decommissioned first.

    A hard veto wins over a VMSS review. Idempotent: may run at classify time and
    again after the lock check. The originally detected idle category is preserved
    so the message still reports what the resource *looked* like.
    """
    c.setdefault("detected_category", c["category"])
    all_vetoes = list(c.get("tags_veto", []))
    if c.get("locks"):
        all_vetoes.append(f"resource lock ({', '.join(c['locks'])})")
    vmss_vetoes = [v for v in all_vetoes if "VMSS" in v]
    hard_vetoes = [v for v in all_vetoes if "VMSS" not in v]
    c["vetoes"] = hard_vetoes + vmss_vetoes
    if hard_vetoes:
        c["confidence"] = "LOW"
        c["recommendation"] = "KEEP/INVESTIGATE — " + "; ".join(hard_vetoes) + \
                              f"  (looked idle: {c['detected_category']})"
        c["category"] = "KEEP_VETO"
    elif vmss_vetoes:
        c["confidence"] = "MEDIUM"
        c["recommendation"] = "REVIEW before delete — " + "; ".join(vmss_vetoes) + \
                              f"  (looked idle: {c['detected_category']}); " \
                              "confirm the scale set is decommissioned first"
        c["category"] = "REVIEW_VMSS"


# ── Phase 1: discovery + config classification ───────────────────────────────

def discover_subscription(sub: dict, do_lb: bool, do_agw: bool) -> dict:
    sub_name = sub["name"]
    candidates: list[dict] = []
    n_lb = n_agw = 0

    if do_lb:
        lbs = az(["network", "lb", "list"], subscription_id=sub["id"]) or []
        n_lb = len(lbs)
        # Backend pools any VMSS targets (incl. scale sets currently scaled to 0).
        vmss_pools = vmss_targeted_pool_ids(sub["id"]) if lbs else set()
        for lb in lbs:
            c = parse_lb(lb, sub)
            lb_pool_ids = {(p.get("id") or "").lower()
                           for p in (lb.get("backendAddressPools") or [])}
            if (vmss_pools & lb_pool_ids
                    and not any("VMSS" in v for v in c["tags_veto"])):
                c["tags_veto"].append("VMSS scale set targets this LB (may be scaled to 0)")
            candidates.append(c)
    if do_agw:
        agws = az(["network", "application-gateway", "list"], subscription_id=sub["id"]) or []
        n_agw = len(agws)
        candidates += [parse_appgw(a, sub) for a in agws]

    # Decide which resources need a traffic metric read:
    #   LB  -> only if it has rules + backends (else config already decides) and Standard SKU
    #   AGW -> only if running, has rules + backends (else config/state decides)
    for c in candidates:
        if c["type"] == "LoadBalancer":
            c["needs_metric"] = (
                not c["is_basic"]
                and (c["rules"] or c["nat_rules"] or c["outbound_rules"])
                and c["backend_members"] > 0
            )
        else:  # ApplicationGateway
            c["needs_metric"] = c["rules"] > 0 and c["backend_members"] > 0

    LOG.log(f"[{sub_name}] {n_lb} LB, {n_agw} App Gateway")
    return {"sub_id": sub["id"], "sub_name": sub_name,
            "n_lb": n_lb, "n_agw": n_agw, "candidates": candidates}


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE   = "1F4E79"
_RED    = "FFC7CE"   # HIGH-confidence delete
_AMBER  = "FFE0B2"   # MEDIUM review
_GREY   = "D9D9D9"   # KEEP / veto / stopped


def _fill_for(c: dict) -> PatternFill:
    conf = c.get("confidence")
    if c.get("category") == "KEEP_VETO":
        return PatternFill("solid", fgColor=_GREY)
    if conf == "HIGH":
        return PatternFill("solid", fgColor=_RED)
    if conf == "MEDIUM":
        return PatternFill("solid", fgColor=_AMBER)
    return PatternFill("solid", fgColor=_GREY)


def _header(ws):
    f = Font(bold=True, color="FFFFFF", size=11)
    fill = PatternFill("solid", fgColor=_BLUE)
    thin = Side(style="thin")
    b = Border(left=thin, right=thin, top=thin, bottom=thin)
    for c in ws[1]:
        c.font, c.fill, c.border = f, fill, b
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    ws.row_dimensions[1].height = 28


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


def build_excel(sub_summaries: list[dict], flagged: list[dict],
                output_path: str, account: dict, days: int, lookback: int) -> None:
    wb = openpyxl.Workbook()
    factor = 365.0 / days

    lbs  = [c for c in flagged if c["type"] == "LoadBalancer"]
    agws = [c for c in flagged if c["type"] == "ApplicationGateway"]
    billing = [c for c in flagged if c["cost"] > 0 and c["category"] not in ("KEEP_VETO", "REVIEW_VMSS")]
    total_cost = sum(c["cost"] for c in billing)
    currency = next((c["currency"] for c in flagged if c["currency"] not in ("N/A", "")), "N/A")

    # ── Sheet 1: Summary ──────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    ws.append(["Load Balancer & Application Gateway — Cleanup Recommendations"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID", account.get("tenantId", "")])
    ws.append(["Active account", account.get("name", "")])
    ws.append(["Cost window", f"Last {days} days"])
    ws.append(["Traffic lookback", f"Last {lookback} days"])
    ws.append([])

    ws.append(["HEADLINE", ""])
    ws.append(["Flagged load balancers", len(lbs)])
    ws.append(["Flagged application gateways", len(agws)])
    ws.append(["  of those, currently billing money", len(billing)])
    ws.append([f"Recoverable cost (last {days}d)", round(total_cost, 2), currency])
    ws.append(["Projected annual saving", round(total_cost * factor, 2), currency])
    ws.append([])

    ws.append(["By category"])
    head = ws.max_row + 1
    ws.append(["Category", "Count", "Confidence", "Meaning"])
    for c in ws[head + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)
    cat_meta = {
        "ORPHANED":        ("HIGH",     "No rules configured — cannot serve"),
        "NO_BACKENDS":     ("HIGH",     "Rules but empty backend pools"),
        "IDLE_NO_TRAFFIC": ("MEDIUM",   f"No traffic/requests in {lookback}d"),
        "REVIEW_VMSS":     ("MEDIUM",   "Looks idle but a VM Scale Set targets it — review before delete"),
        "KEEP_VETO":       ("LOW",      "Looks idle but a safety veto applies"),
    }
    by_cat: dict[str, int] = defaultdict(int)
    for c in flagged:
        by_cat[c["category"]] += 1
    for cat, n in sorted(by_cat.items(), key=lambda x: -x[1]):
        conf, meaning = cat_meta.get(cat, ("-", ""))
        ws.append([cat, n, conf, meaning])
    ws.append([])

    ws.append(["Per-subscription"])
    head = ws.max_row + 1
    ws.append(["Subscription", "LBs", "App Gateways", "Flagged", "Billing", f"Cost ({days}d)", "Currency"])
    for c in ws[head + 1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor=_GREY)
    per: dict[str, dict] = defaultdict(lambda: {"lb": 0, "agw": 0, "flag": 0, "bill": 0, "cost": 0.0, "cur": "N/A"})
    for s in sub_summaries:
        per[s["sub_name"]]["lb"] = s["n_lb"]
        per[s["sub_name"]]["agw"] = s["n_agw"]
    for c in flagged:
        d = per[c["sub_name"]]
        d["flag"] += 1
        if c["cost"] > 0 and c["category"] not in ("KEEP_VETO", "REVIEW_VMSS"):
            d["bill"] += 1
            d["cost"] += c["cost"]
            if c["currency"] not in ("N/A", ""):
                d["cur"] = c["currency"]
    for sub, d in sorted(per.items(), key=lambda x: -x[1]["cost"]):
        ws.append([sub, d["lb"], d["agw"], d["flag"], d["bill"], round(d["cost"], 2), d["cur"]])
    _widths(ws, [46, 8, 14, 10, 10, 14, 10])

    # ── Sheet 2: Load Balancers ───────────────────────────────────────────────
    ws2 = wb.create_sheet("Load Balancers")
    lb_cols = ["Category", "Confidence", "Recommendation", "Subscription", "Resource Group",
               "Name", "Location", "SKU", "Exposure", "LB Rules", "NAT", "Outbound",
               "Backends", f"Traffic ({lookback}d)", f"Cost ({days}d)", "Annual",
               "Currency", "Vetoes / Notes", "Resource ID"]
    ws2.append(lb_cols)
    _header(ws2)
    order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2, "-": 3}
    for c in sorted(lbs, key=lambda x: (order.get(x["confidence"], 9), -x["cost"])):
        notes = "; ".join(c.get("vetoes", []) + c.get("tags_note", []))
        ws2.append([
            c["category"], c["confidence"], c["recommendation"], c["sub_name"],
            c["resource_group"], c["name"], c["location"], c["sku"], c["exposure"],
            c["rules"], c["nat_rules"], c["outbound_rules"], c["backend_members"],
            c["traffic_display"], round(c["cost"], 2), round(c["cost"] * factor, 2),
            c["currency"], notes, c["resource_id"],
        ])
        _row_fill(ws2, ws2.max_row, _fill_for(c))
    _widths(ws2, [15, 11, 42, 26, 24, 26, 13, 10, 9, 9, 6, 9, 9, 16, 12, 12, 9, 30, 80])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    # ── Sheet 3: Application Gateways ──────────────────────────────────────────
    ws3 = wb.create_sheet("Application Gateways")
    agw_cols = ["Category", "Confidence", "Recommendation", "Subscription", "Resource Group",
                "Name", "Location", "Tier", "State", "Routing Rules", "Backends",
                f"Requests ({lookback}d)", f"Cost ({days}d)", "Annual", "Currency",
                "Vetoes / Notes", "Resource ID"]
    ws3.append(agw_cols)
    _header(ws3)
    for c in sorted(agws, key=lambda x: (order.get(x["confidence"], 9), -x["cost"])):
        notes = "; ".join(c.get("vetoes", []) + c.get("tags_note", []))
        ws3.append([
            c["category"], c["confidence"], c["recommendation"], c["sub_name"],
            c["resource_group"], c["name"], c["location"], c["sku"],
            c["operational_state"], c["rules"], c["backend_members"],
            c["traffic_display"], round(c["cost"], 2), round(c["cost"] * factor, 2),
            c["currency"], notes, c["resource_id"],
        ])
        _row_fill(ws3, ws3.max_row, _fill_for(c))
    _widths(ws3, [15, 11, 44, 26, 24, 24, 13, 13, 10, 12, 9, 16, 12, 12, 9, 30, 80])
    ws3.freeze_panes = "A2"
    if ws3.max_row > 1:
        ws3.auto_filter.ref = ws3.dimensions

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Recommend idle/orphaned Azure Load Balancers & Application Gateways for cleanup.")
    p.add_argument("--test", action="store_true",
                   help="Run end-to-end on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID.")
    p.add_argument("--lb-only", action="store_true", help="Only scan Load Balancers.")
    p.add_argument("--appgw-only", action="store_true", help="Only scan Application Gateways.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--lookback-days", type=int, default=90,
                   help="Traffic idle window in days (default 90; capped at metric retention).")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-resource lock lookup (faster, but drops a safety veto).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions that are not in 'Enabled' state.")
    p.add_argument("--output", default=None, help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Path to a client's isolated Azure CLI config dir (e.g. ~/.eptura).")
    return p.parse_args()


def _resource_count(sub: dict, do_lb: bool, do_agw: bool) -> int:
    n = 0
    if do_lb:
        n += len(az(["network", "lb", "list"], subscription_id=sub["id"], quiet=True) or [])
    if do_agw:
        n += len(az(["network", "application-gateway", "list"], subscription_id=sub["id"], quiet=True) or [])
    return n


def select_subscriptions(args, subs: list[dict], do_lb: bool, do_agw: bool) -> list[dict]:
    if args.sub:
        match = [s for s in subs if args.sub.lower() in (s["name"].lower(), s["id"].lower())]
        if not match:
            match = [s for s in subs if args.sub.lower() in s["name"].lower()]
        if not match:
            print(f"ERROR: no subscription matched '{args.sub}'.")
            sys.exit(1)
        return match[:1]
    if args.test:
        LOG.log("TEST MODE: probing resource counts to pick the richest subscription …")
        counts: list[tuple[int, dict]] = []
        with ThreadPoolExecutor(max_workers=MAX_SUB_WORKERS) as ex:
            futs = {ex.submit(_resource_count, s, do_lb, do_agw): s for s in subs}
            for fut in as_completed(futs):
                counts.append((fut.result(), futs[fut]))
        counts.sort(key=lambda x: -x[0])
        chosen = counts[0][1]
        LOG.log(f"TEST MODE: selected '{chosen['name']}' ({counts[0][0]} resources)")
        return [chosen]
    return subs


def main() -> None:
    global _AZURE_CONFIG_DIR
    args = parse_args()

    do_lb  = not args.appgw_only
    do_agw = not args.lb_only
    lookback = max(1, min(args.lookback_days, METRIC_RETENTION_DAYS))
    if lookback != args.lookback_days:
        LOG.log(f"NOTE: lookback clamped to {lookback}d (platform metric retention).")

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
    start_date = (now - timedelta(days=args.days)).strftime("%Y-%m-%d")
    end_date   = now.strftime("%Y-%m-%d")
    m_start = (now - timedelta(days=lookback)).strftime("%Y-%m-%dT%H:%M:%SZ")
    m_end   = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    LOG.log(f"Cost window: {start_date} → {end_date} ({args.days}d) | Traffic lookback: {lookback}d")

    subs = get_subscriptions(args.include_disabled_subs)
    if not subs:
        print("No subscriptions found.")
        sys.exit(1)
    LOG.log(f"Found {len(subs)} subscription(s).")

    subs = select_subscriptions(args, subs, do_lb, do_agw)
    if args.test or args.sub:
        LOG.log(f"Running on 1 subscription: {subs[0]['name']}")

    # ── Phase 1: discovery + config classification ───────────────────────────
    LOG.log(f"\n=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    resources: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s, do_lb, do_agw): s for s in subs}
        for fut in as_completed(futs):
            try:
                res = fut.result()
                sub_summaries.append(res)
                resources.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{futs[fut]['name']}]: {exc}")
    LOG.log(f"Phase 1 done — {len(resources)} resource(s) discovered.")

    # ── Phase 2: traffic metrics (only for resources that config can't decide) ─
    need_metric = [r for r in resources if r.get("needs_metric")]
    if need_metric:
        LOG.log(f"\n=== Phase 2: Traffic metrics — {len(need_metric)} resource(s), "
                f"{lookback}d window ({MAX_METRIC_WORKERS} parallel) ===")

        def fetch_metric(r: dict) -> None:
            metrics = LB_METRICS if r["type"] == "LoadBalancer" else AGW_METRICS
            totals, ok = get_metric_totals(r["resource_id"], metrics, m_start, m_end)
            r["metrics"], r["metric_ok"] = totals, ok

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            futs = {ex.submit(fetch_metric, r): r for r in need_metric}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR metric {futs[fut]['name']}: {exc}")
        LOG.log("Phase 2 done.")
    for r in resources:
        r.setdefault("metrics", {})
        r.setdefault("metric_ok", False)

    # ── Phase 3: classify (config + metrics) -> flagged list ─────────────────
    flagged: list[dict] = []
    for r in resources:
        keep = classify_lb(r, lookback) if r["type"] == "LoadBalancer" else classify_appgw(r, lookback)
        r.setdefault("locks", [])
        if keep:
            flagged.append(r)

    # ── Phase 4: lock veto (only the flagged delete-candidates) ──────────────
    if not args.no_lock_check and flagged:
        targets = [c for c in flagged if c["category"] not in ("ACTIVE",)]
        LOG.log(f"\n=== Phase 4: Lock check — {len(targets)} candidate(s) ===")

        def fetch_lock(c: dict) -> None:
            names, ok = get_locks(c["resource_id"])
            c["locks"] = names

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            futs = {ex.submit(fetch_lock, c): c for c in targets}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception:
                    pass
        # Re-apply vetoes now that locks are known.
        for c in targets:
            _apply_vetoes(c)
        LOG.log("Phase 4 done.")

    # ── Phase 5: actual cost — ONE grouped CM call per subscription ──────────
    subs_with = sorted({c["sub_id"] for c in flagged})
    if subs_with:
        LOG.log(f"\n=== Phase 5: Cost fetch — 1 grouped call × {len(subs_with)} sub(s) "
                f"({MAX_COST_WORKERS} parallel) ===")
        name_by_id = {c["sub_id"]: c["sub_name"] for c in flagged}
        cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
        lock = threading.Lock()

        def fetch_cost(sub_id: str) -> None:
            cmap = get_sub_cost_map(sub_id, start_date, end_date)
            with lock:
                cost_maps[sub_id] = cmap
            LOG.log(f"  [{name_by_id.get(sub_id,'')[:30]}] priced {len(cmap)} resource(s)")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs = {ex.submit(fetch_cost, sid): sid for sid in subs_with}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {futs[fut][:8]}: {exc}")

        for c in flagged:
            cmap = cost_maps.get(c["sub_id"], {})
            c["cost"], c["currency"] = cmap.get(c["resource_id"].lower(), (0.0, "N/A"))
        LOG.log("Phase 5 done.")
    else:
        for c in flagged:
            c["cost"], c["currency"] = 0.0, "N/A"

    # ── Output ────────────────────────────────────────────────────────────────
    factor = 365.0 / args.days
    billing = [c for c in flagged if c["cost"] > 0 and c["category"] not in ("KEEP_VETO", "REVIEW_VMSS")]
    total_cost = sum(c["cost"] for c in billing)
    currency = next((c["currency"] for c in flagged if c["currency"] not in ("N/A", "")), "N/A")

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Flagged resources           : {len(flagged)}")
    LOG.log(f"  load balancers            : {sum(1 for c in flagged if c['type']=='LoadBalancer')}")
    LOG.log(f"  application gateways      : {sum(1 for c in flagged if c['type']=='ApplicationGateway')}")
    LOG.log(f"  currently billing money   : {len(billing)}")
    LOG.log(f"Recoverable cost (last {args.days}d): {total_cost:.2f} {currency}")
    LOG.log(f"Projected annual saving     : {total_cost * factor:.2f} {currency}")

    tenant = (account.get("tenantId") or "tenant")[:8]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag = "TEST_" if (args.test or args.sub) else ""
    if _AZURE_CONFIG_DIR:
        client = os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") or tenant
    else:
        client = tenant
    out = args.output or f"lb_cleanup_{tag}{client}_{ts}.xlsx"
    build_excel(sub_summaries, flagged, out, account, args.days, lookback)

    # Console table — costliest / highest-confidence first
    order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2, "-": 3}
    top = sorted(flagged, key=lambda x: (order.get(x["confidence"], 9), -x["cost"]))[:30]
    if top:
        LOG.log("")
        LOG.log(f"{'Conf':<9}{'Category':<16}{'Type':<12}{'Name':<30}{'Cost':>9}  Sub")
        LOG.log("-" * 104)
        for c in top:
            typ = "LB" if c["type"] == "LoadBalancer" else "AppGW"
            LOG.log(f"{c['confidence']:<9}{c['category']:<16}{typ:<12}{c['name'][:29]:<30}"
                    f"{c['cost']:>9.2f}  {c['sub_name'][:30]}")


if __name__ == "__main__":
    main()
