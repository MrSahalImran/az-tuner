#!/usr/bin/env python3
"""
lb_cleaner_json.py

JSON variant of lb_cleaner.py. Finds idle / orphaned Azure LOAD BALANCERS and
APPLICATION GATEWAYS across a tenant and emits a single recommendation CATEGORY in
the shared FinOps JSON shape — one recommendation per resource.

This is the network-LB sibling of cleaner_json.py (App Service Plans) and follows
the SAME output contract:
  * produces JSON only (no Excel),
  * rolling LAST-30-DAYS cost window from the run date (via --days), traffic
    lookback default 30d (via --lookback-days),
  * supports --category-json-output for a combining wrapper,
  * tracks per-subscription failures in the category metadata (use --strict to abort),
  * region emitted as the ARM code (e.g. "uksouth"); `action` is a top-level field.

CATEGORY
--------
  factorKey = "cleaner_lb_specialized"

PER-RESOURCE CLASSIFICATION
---------------------------
  ORPHANED        no routing rules -> cannot pass traffic (clutter)           HIGH
  NO_BACKENDS     rules but every backend pool empty                          HIGH
  IDLE_NO_TRAFFIC rules + backends but zero traffic over the lookback window  MEDIUM
  NAT_ONLY        no LB backends; only inbound NAT (jump-box) + zero traffic  MEDIUM
  OUTBOUND_ONLY   no LB backends; only outbound (SNAT egress) + zero traffic  MEDIUM
  REVIEW_VMSS     looks idle but a VM Scale Set targets it (may be scaled 0)  MEDIUM
  REVIEW_RECENT   looks orphaned but created/changed very recently / in-flight MEDIUM
  REVIEW_REFERENCED a Traffic Manager / Front Door target points at it (DR?)  MEDIUM
  KEEP_SYSTEM_MANAGED  AKS / platform-managed resource — never delete manually LOW
  KEEP_VETO       looks idle but a lock / protective / IaC tag applies        LOW
  (ACTIVE resources are not emitted.)

USAGE
-----
  AZURE_CONFIG_DIR=~/.eptura az login
  python3 lb_cleaner_json.py --config-dir ~/.eptura                 # envelope JSON
  python3 lb_cleaner_json.py --test
  python3 lb_cleaner_json.py --category-json-output lb.json          # category only (wrapper)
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

# ── Category identity ─────────────────────────────────────────────────────────
FACTOR_KEY = "cleaner_lb_specialized"
SCRIPT_NAME = "lb_cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_SUB_WORKERS    = 8    # parallel subscription discovery (ARM reads)
MAX_METRIC_WORKERS = 8    # parallel Azure Monitor metric reads
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM      = 20   # 20 calls/min across whole tenant (Azure hard limit)
CM_SUB_RPM         = 4    # 4 calls/min per subscription (Azure hard limit)
MAX_RETRIES        = 6
RETRY_BASE_SEC     = 15.0

METRIC_RETENTION_DAYS = 90   # platform metrics retention ceiling for P1D rollups
RECENT_ACTIVITY_DAYS  = 7    # a HIGH-confidence delete on a resource created/changed within
                             # this window is downgraded to REVIEW — it may be mid-deployment.

# Tags that mean "leave it alone" (hard veto) and "managed by code" (hard veto).
PROTECT_TAG_TOKENS = {
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover",
}
IAC_TAG_TOKENS = {"terraform", "bicep", "pulumi", "iac", "managed-by", "managedby", "arm-template"}
NOTE_TAG_KEYS = {"owner", "team", "costcenter", "cost-center", "env", "environment"}
# ─────────────────────────────────────────────────────────────────────────────

_AZURE_CONFIG_DIR: str | None = None


def _az_env() -> dict[str, str] | None:
    if not _AZURE_CONFIG_DIR:
        return None
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = _AZURE_CONFIG_DIR
    return env


class ProgressLogger:
    """Thread-safe stderr progress logger (stdout stays clean for JSON consumers)."""

    def __init__(self) -> None:
        self._lock  = threading.Lock()
        self._start = time.monotonic()

    def log(self, msg: str) -> None:
        elapsed = time.monotonic() - self._start
        with self._lock:
            print(f"[{elapsed:7.1f}s] {msg}", flush=True, file=sys.stderr)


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
    account, stderr = _run_az(["account", "show"])
    if not account:
        where = f"in config dir '{_AZURE_CONFIG_DIR}'" if _AZURE_CONFIG_DIR else "in the default session"
        print(f"ERROR: no active Azure session {where}.", file=sys.stderr)
        print("       Log in first, then re-run. For an isolated client session:", file=sys.stderr)
        print("         AZURE_CONFIG_DIR=~/.eptura az login   ->   --config-dir ~/.eptura", file=sys.stderr)
        if stderr:
            print(f"       ({stderr[:160]})", file=sys.stderr)
        sys.exit(1)
    return account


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


def _arm_region(region: str) -> str:
    """Azure display name -> ARM region code: 'UK South' -> 'uksouth'."""
    return "".join((region or "").split()).lower()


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


def _is_aks_managed(resource: dict) -> bool:
    """True if this LB / App Gateway is an AKS-managed *system* resource: it lives in an
    AKS node resource group (MC_*), is the cluster's 'kubernetes' / 'kubernetes-internal'
    load balancer, or carries an aks-managed tag. Such resources are owned by the AKS
    control plane and must never be deleted manually — they can look idle / empty during
    node scale-to-zero, which would otherwise read as ORPHANED / NO_BACKENDS."""
    if (resource.get("resourceGroup") or "").upper().startswith("MC_"):
        return True
    if (resource.get("name") or "").lower() in ("kubernetes", "kubernetes-internal"):
        return True
    return any(k.startswith("aks-managed") for k in tags_of(resource))


# ── Azure Monitor metrics ───────────────────────────────────────────────────—

# Azure Monitor `metrics list` caps a single response at the most recent ~31 days
# and SILENTLY drops anything older (no error), regardless of interval. A single
# call for a 60/90-day lookback therefore only ever sees ~31 days — which
# for an idle-resource cleaner is the dangerous direction (missed traffic => false
# "idle"). Split the window into <=30-day chunks (a <=30-day lookback stays one
# call) and sum. Chunk boundaries are contiguous, so each day's total is counted
# exactly once (an interior day as one full bucket, a boundary day as two partial
# buckets that sum to the full day) — no dedup needed, no double-counting.
_METRIC_CHUNK_DAYS = 30


def get_metric_totals(resource_id: str, metrics: list[str],
                      start_iso: str, end_iso: str) -> tuple[dict[str, float], bool]:
    """Sum each metric over the window. Returns ({metric: total}, success)."""
    start = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
    end = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
    totals = {m: 0.0 for m in metrics}

    seg_start = start
    while seg_start < end:
        seg_end = min(seg_start + timedelta(days=_METRIC_CHUNK_DAYS), end)
        result = az([
            "monitor", "metrics", "list",
            "--resource", resource_id,
            "--metric", *metrics,
            "--aggregation", "Total",
            "--start-time", seg_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "--end-time", seg_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "--interval", "P1D",
        ], quiet=True)
        # Fail-safe: a dropped chunk would undercount traffic (=> false "idle"),
        # so any chunk error invalidates the whole read (caller marks it unknown).
        if not result:
            return totals, False
        for v in result.get("value", []):
            mname = (v.get("name") or {}).get("value") or ""
            if mname not in totals:
                continue
            for ts in v.get("timeseries", []):
                for d in ts.get("data", []):
                    t = d.get("total")
                    if t:
                        totals[mname] += float(t)
        seg_start = seg_end

    return totals, True


# Effective locks are checked at THREE scopes — the resource, its resource group, and
# its subscription — because a CanNotDelete/ReadOnly lock INHERITS downward. The RG /
# subscription lists use $filter=atScope() so only locks defined AT those scopes count;
# a lock on a *sibling* resource in the same group (e.g. an ASR-Lock on a replica disk)
# must NOT veto this resource. RG/subscription results are cached — many candidates
# share them. (Management-group-scoped locks are not resolved.)
_LOCK_API = "api-version=2016-09-01"
_lock_scope_cache: dict[str, tuple[list[str], bool]] = {}
_lock_cache_lock = threading.Lock()


def _locks_at_scope(url: str) -> tuple[list[str], bool]:
    """Return (lock_names, ok) for an ARM lock-list URL. Successful reads are cached by
    URL so a shared resource-group / subscription scope is queried only once."""
    with _lock_cache_lock:
        cached = _lock_scope_cache.get(url)
    if cached is not None:
        return cached
    result = az(["rest", "--method", "get", "--url", url], quiet=True)
    if result is None:
        return [], False          # best-effort; don't cache a transient failure
    out = ([l.get("name", "lock") for l in (result.get("value") or [])], True)
    with _lock_cache_lock:
        _lock_scope_cache[url] = out
    return out


def get_locks(resource_id: str) -> tuple[list[str], bool]:
    """Return (effective_lock_names, ok), honouring locks that apply to the resource by
    INHERITANCE — checked at the resource, its resource group, and its subscription.
    The RG/subscription scopes use $filter=atScope() so a lock on a sibling resource in
    the same group does not count. Best-effort: an unreadable scope is skipped, not
    treated as locked. Needs read on Microsoft.Authorization/locks."""
    base = "https://management.azure.com"
    urls = [f"{base}{resource_id}/providers/Microsoft.Authorization/locks?{_LOCK_API}"]
    parts = resource_id.strip("/").split("/")
    seg = {parts[i].lower(): parts[i + 1] for i in range(0, len(parts) - 1, 2)}
    sub, rg = seg.get("subscriptions"), seg.get("resourcegroups")
    if sub and rg:
        urls.append(f"{base}/subscriptions/{sub}/resourceGroups/{rg}"
                    f"/providers/Microsoft.Authorization/locks?$filter=atScope()&{_LOCK_API}")
    if sub:
        urls.append(f"{base}/subscriptions/{sub}"
                    f"/providers/Microsoft.Authorization/locks?$filter=atScope()&{_LOCK_API}")
    names: list[str] = []
    ok = False
    for url in urls:
        found, scope_ok = _locks_at_scope(url)
        ok = ok or scope_ok
        names += found
    return names, ok


# ── Cost Management ───────────────────────────────────────────────────────────

NETWORK_LB_TYPES = [
    "Microsoft.Network/loadBalancers", "microsoft.network/loadbalancers",
    "Microsoft.Network/applicationGateways", "microsoft.network/applicationgateways",
]


def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for LB + AppGW."""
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
    configured to use (even when scaled to 0)."""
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


def resource_activity_times(sub_id: str) -> dict[str, tuple[str, str]]:
    """{resource_id_lower: (createdTime, changedTime)} for every LB + App Gateway in the
    subscription, via the ARM resources collection with $expand=createdTime,changedTime
    (the network provider's own GET does not surface these). Best-effort: returns {} on
    failure, and the caller then simply skips the recency downgrade (prior behaviour)."""
    out: dict[str, tuple[str, str]] = {}
    api = "api-version=2021-04-01&$expand=createdTime,changedTime"
    for rtype in ("Microsoft.Network/loadBalancers", "Microsoft.Network/applicationGateways"):
        url = (f"https://management.azure.com/subscriptions/{sub_id}/resources"
               f"?{api}&$filter=resourceType eq '{rtype}'")
        pages = 0
        while url and pages < 20:
            page = az(["rest", "--method", "get", "--url", url],
                      subscription_id=sub_id, quiet=True)
            if not page:
                break
            for r in page.get("value", []):
                rid = (r.get("id") or "").lower()
                if rid:
                    out[rid] = (r.get("createdTime") or "", r.get("changedTime") or "")
            url = page.get("nextLink")
            pages += 1
    return out


# ── Inbound-reference detection (Traffic Manager / Front Door) ────────────────
# A public LB / App Gateway can receive traffic INDIRECTLY: a Traffic Manager endpoint
# or a Front Door origin points at its public IP (by resource id, IP, or FQDN). Such a
# resource often shows ZERO direct traffic — classically a DR / failover / standby
# endpoint — so "idle" here is a false positive that must NOT be counted as recoverable
# savings or recommended for deletion. We resolve this cross-subscription with two
# tenant-wide Azure Resource Graph queries (via az rest — no CLI extension needed).

def _resource_graph(query: str) -> list[dict]:
    """Run a Resource Graph KQL query tenant-wide and return all rows (objectArray).
    Best-effort: [] on failure. Handles skip-token paging."""
    url = ("https://management.azure.com/providers/Microsoft.ResourceGraph/resources"
           "?api-version=2022-10-01")
    rows: list[dict] = []
    skip = None
    for _ in range(50):                                    # paging guard
        opts: dict[str, Any] = {"resultFormat": "objectArray", "$top": 1000}
        if skip:
            opts["$skipToken"] = skip
        page = az(["rest", "--method", "post", "--url", url,
                   "--body", json.dumps({"query": query, "options": opts})], quiet=True)
        if not page:
            break
        rows.extend(page.get("data") or [])
        skip = page.get("$skipToken")
        if not skip:
            break
    return rows


def collect_inbound_references() -> set[str]:
    """Tenant-wide set of lowercased strings that a Traffic Manager endpoint or Front Door
    origin uses to point at a backend: endpoint FQDNs / target-resource-ids, classic Front
    Door backend addresses, and AFD origin host names / azureOrigin ids."""
    query = ("Resources | where type in~ ("
             "'microsoft.network/trafficmanagerprofiles',"
             "'microsoft.network/frontdoors',"
             "'microsoft.cdn/profiles/origingroups/origins') "
             "| project type, properties")
    refs: set[str] = set()
    for row in _resource_graph(query):
        t = (row.get("type") or "").lower()
        props = row.get("properties") or {}
        if t.endswith("trafficmanagerprofiles"):
            for ep in props.get("endpoints") or []:
                for src in (ep.get("properties") or {}, ep):
                    for k in ("target", "targetResourceId"):
                        v = src.get(k)
                        if v:
                            refs.add(str(v).lower())
        elif t.endswith("frontdoors"):
            for bp in props.get("backendPools") or []:
                bpp = bp.get("properties") or bp
                for be in bpp.get("backends") or []:
                    v = be.get("address")
                    if v:
                        refs.add(str(v).lower())
        elif t.endswith("origins"):
            v = props.get("hostName")
            if v:
                refs.add(str(v).lower())
            azo = (props.get("azureOrigin") or {}).get("id")
            if azo:
                refs.add(str(azo).lower())
    return refs


def collect_public_ip_map() -> dict[str, tuple[str, str]]:
    """{public_ip_resource_id_lower: (ip_address_lower, fqdn_lower)} for every public IP
    in the tenant — used to translate an LB/AGW frontend into the IP / FQDN a Traffic
    Manager or Front Door target would reference."""
    query = ("Resources | where type =~ 'microsoft.network/publicipaddresses' "
             "| project id, ip=tostring(properties.ipAddress), "
             "fqdn=tostring(properties.dnsSettings.fqdn)")
    out: dict[str, tuple[str, str]] = {}
    for row in _resource_graph(query):
        rid = (row.get("id") or "").lower()
        if rid:
            out[rid] = ((row.get("ip") or "").lower(), (row.get("fqdn") or "").lower())
    return out


def mark_referenced(resources: list[dict]) -> int:
    """Flag each LB / App Gateway that a Traffic Manager endpoint or Front Door origin
    points at (by public-IP resource id, IP address, or FQDN). Sets c['referenced'] and
    c['ref_hits']. Returns the count flagged. Best-effort — a Resource Graph failure just
    leaves everything unflagged (prior behaviour)."""
    if not resources:
        return 0
    refs = collect_inbound_references()
    if not refs:
        return 0
    pip_map = collect_public_ip_map()
    n = 0
    for c in resources:
        match: set[str] = set()
        for pid in c.get("public_ip_ids") or []:
            pid_l = pid.lower()
            match.add(pid_l)
            ip, fqdn = pip_map.get(pid_l, ("", ""))
            if ip:
                match.add(ip)
            if fqdn:
                match.add(fqdn)
        hits = sorted(match & refs)
        if hits:
            c["referenced"] = True
            c["ref_hits"] = hits
            n += 1
    return n


def _public_ip_ids(resource: dict) -> list[str]:
    """Public-IP resource ids attached to a resource's frontend IP configurations."""
    ids: list[str] = []
    for fe in resource.get("frontendIPConfigurations") or []:
        pip = (fe.get("publicIPAddress") or {}).get("id")
        if pip:
            ids.append(pip)
    return ids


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
        "nat_pools":      len(lb.get("inboundNatPools") or []),
        "outbound_rules": len(lb.get("outboundRules") or []),
        "backend_pools":  len(pools),
        "backend_members": members,
        "operational_state": "-",
        "provisioning_state": lb.get("provisioningState") or "",
        "system_managed": "AKS" if _is_aks_managed(lb) else "",
        "public_ip_ids":  _public_ip_ids(lb),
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
        "nat_pools":      0,
        "outbound_rules": 0,
        "backend_pools":  len(pools),
        "backend_members": members,
        "operational_state": agw.get("operationalState") or "Unknown",
        "provisioning_state": agw.get("provisioningState") or "",
        "system_managed": "AKS" if _is_aks_managed(agw) else "",
        "public_ip_ids":  _public_ip_ids(agw),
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

    # Inbound NAT (rules / pools) and outbound (SNAT) rules are traffic-carrying paths
    # that exist even when every load-balancing backend pool is empty — a NAT jump-box
    # (RDP/SSH to a VM or VMSS) or a dedicated egress LB. Such an LB is NOT orphaned and
    # must never be a HIGH auto-delete: deleting it severs admin access or internet
    # egress. Both therefore block ORPHANED and NO_BACKENDS; an idle one with no LB
    # backends surfaces as NAT_ONLY / OUTBOUND_ONLY (review, not delete).
    has_nat = bool(c["nat_rules"] or c["nat_pools"])
    has_outbound = bool(c["outbound_rules"])
    if c["rules"] == 0 and not has_nat and not has_outbound:
        c["category"]   = "ORPHANED"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE — no rules; cannot pass traffic (clutter)"
    elif c["backend_members"] == 0 and not has_nat and not has_outbound:
        c["category"]   = "NO_BACKENDS"
        c["confidence"] = "HIGH"
        c["recommendation"] = "DELETE/REVIEW — rules present but no backend targets"
    elif traffic_known and traffic == 0:
        if c["backend_members"] == 0 and has_nat:
            c["category"]   = "NAT_ONLY"
            c["confidence"] = "MEDIUM"
            c["recommendation"] = (f"REVIEW — no load-balancing backends; only inbound NAT "
                                   f"(jump-box / RDP-SSH) and zero traffic in {lookback}d. "
                                   f"Confirm no admin access relies on it before deleting.")
        elif c["backend_members"] == 0 and has_outbound:
            c["category"]   = "OUTBOUND_ONLY"
            c["confidence"] = "MEDIUM"
            c["recommendation"] = (f"REVIEW — no load-balancing backends; only outbound (SNAT "
                                   f"egress) rules and zero traffic in {lookback}d. Confirm no "
                                   f"workload relies on it for internet egress before deleting.")
        else:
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
    """Downgrade a delete-candidate when a safety signal applies (AKS / lock / tag / VMSS).
    Idempotent — runs at classify time and again after the lock check."""
    c.setdefault("detected_category", c["category"])
    # System-managed (AKS) wins over everything: never recommend deleting it.
    if c.get("system_managed"):
        c["confidence"] = "LOW"
        c["vetoes"] = [f"{c['system_managed']}-managed system resource — do not delete manually"]
        c["recommendation"] = (f"KEEP — {c['system_managed']}-managed system resource "
                               f"(looked idle: {c['detected_category']}); owned by the platform, "
                               f"delete only by removing the parent service")
        c["category"] = "KEEP_SYSTEM_MANAGED"
        return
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


def _parse_arm_time(s: str | None) -> datetime | None:
    """Parse an ARM createdTime/changedTime (ISO-8601, possibly with a trailing 'Z' and
    up to 7 fractional-second digits) into an aware datetime, or None if unparseable."""
    if not s:
        return None
    t = s.strip()
    if t.endswith("Z"):
        t = t[:-1] + "+00:00"
    if "." in t:                                   # clamp >6 fractional digits for fromisoformat
        base, frac = t.split(".", 1)
        digits = ""
        for ch in frac:
            if ch.isdigit():
                digits += ch
            else:
                break
        t = f"{base}.{digits[:6]}{frac[len(digits):]}"
    try:
        dt = datetime.fromisoformat(t)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _apply_recency(c: dict, now: datetime) -> None:
    """Downgrade a HIGH-confidence hard-delete (ORPHANED / NO_BACKENDS) when the resource
    was created or last modified within RECENT_ACTIVITY_DAYS, or is still provisioning —
    it may be mid-deployment (backends not attached yet), not truly abandoned. Leaves any
    other category untouched (a real veto already downgraded it)."""
    if c["category"] not in ("ORPHANED", "NO_BACKENDS"):
        return
    state = (c.get("provisioning_state") or "").lower()
    in_flight = state in ("updating", "creating", "deleting")
    ts = max((t for t in (_parse_arm_time(c.get("created_time")),
                          _parse_arm_time(c.get("changed_time"))) if t), default=None)
    age = (now - ts).total_seconds() / 86400.0 if ts else None
    recent = age is not None and age <= RECENT_ACTIVITY_DAYS
    if not (recent or in_flight):
        return
    c.setdefault("detected_category", c["category"])
    when = (f"created/modified {age:.1f}d ago" if recent
            else f"still provisioning (state={c.get('provisioning_state')})")
    c["confidence"] = "MEDIUM"
    c["recommendation"] = (f"REVIEW — looks {c['detected_category']} but {when}; may be mid-"
                           f"deployment. Confirm it is not under active build before deleting.")
    c["category"] = "REVIEW_RECENT"


def _apply_referenced(c: dict) -> None:
    """Downgrade an ORPHANED / NO_BACKENDS / IDLE_NO_TRAFFIC candidate that a Traffic
    Manager endpoint or Front Door origin points at: it may receive traffic indirectly or
    be a DR / failover target that legitimately shows zero DIRECT traffic. Removes it from
    the delete path AND the recoverable-savings rollup (-> REVIEW_REFERENCED, MEDIUM)."""
    if not c.get("referenced"):
        return
    if c["category"] not in ("ORPHANED", "NO_BACKENDS", "IDLE_NO_TRAFFIC"):
        return
    c.setdefault("detected_category", c["category"])
    hits = ", ".join(c.get("ref_hits", [])[:3]) or "an external service"
    c["confidence"] = "MEDIUM"
    c["recommendation"] = (f"REVIEW — a Traffic Manager / Front Door target points at this "
                           f"resource ({hits}); it may receive traffic indirectly or be a DR / "
                           f"failover endpoint (looked idle: {c['detected_category']}). Confirm it "
                           f"is truly unused before deleting.")
    c["category"] = "REVIEW_REFERENCED"


# ── Phase 1: discovery + config classification ───────────────────────────────

def discover_subscription(sub: dict, do_lb: bool, do_agw: bool) -> dict:
    sub_name = sub["name"]
    candidates: list[dict] = []
    n_lb = n_agw = 0

    if do_lb:
        lbs = az(["network", "lb", "list"], subscription_id=sub["id"]) or []
        n_lb = len(lbs)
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

    # Created / last-modified timestamps (best-effort) to spare freshly-provisioned or
    # in-flight resources from a HIGH-confidence delete (see _apply_recency).
    act_times = resource_activity_times(sub["id"]) if candidates else {}
    for c in candidates:
        c["created_time"], c["changed_time"] = act_times.get(c["resource_id"].lower(), ("", ""))

    for c in candidates:
        if c["type"] == "LoadBalancer":
            # Measure traffic whenever config can't already condemn the LB: a live
            # load-balancing path (rules + members) OR any inbound NAT (rules/pools) OR
            # outbound (SNAT) path — the last two forward even with empty backend pools.
            # A read is skipped only for Basic SKUs and config-decided ORPHANED /
            # NO_BACKENDS.
            c["needs_metric"] = (not c["is_basic"]) and bool(
                (c["backend_members"] > 0 and c["rules"])
                or c["nat_rules"] or c["nat_pools"] or c["outbound_rules"]
            )
        else:  # ApplicationGateway
            c["needs_metric"] = c["rules"] > 0 and c["backend_members"] > 0

    LOG.log(f"[{sub_name}] {n_lb} LB, {n_agw} App Gateway")
    return {"sub_id": sub["id"], "sub_name": sub_name,
            "n_lb": n_lb, "n_agw": n_agw, "candidates": candidates}


# ── Window ────────────────────────────────────────────────────────────────────

def last_n_days(now: datetime, days: int) -> tuple[str, str, str]:
    start = now - timedelta(days=days)
    return (start.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"),
            f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})")


# ── Recommendation mapping ────────────────────────────────────────────────────

# Categories whose billed cost is genuinely recoverable (safe-to-delete intent). All the
# review / keep categories — KEEP_VETO, KEEP_SYSTEM_MANAGED, REVIEW_VMSS, REVIEW_RECENT,
# REVIEW_REFERENCED, NAT_ONLY, OUTBOUND_ONLY (each a live or conditional path) — are NOT
# counted as savings.
RECOVERABLE_CATEGORIES = {"ORPHANED", "NO_BACKENDS", "IDLE_NO_TRAFFIC"}
CONFIDENCE_ORDER = {"HIGH": 0, "MEDIUM": 1, "LOW": 2, "-": 3}


def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def _type_slug(c: dict) -> str:
    return "load_balancer" if c["type"] == "LoadBalancer" else "application_gateway"


def _action_for(c: dict) -> str:
    cat = c["category"]
    t = _type_slug(c)
    if cat in ("ORPHANED", "NO_BACKENDS"):
        return f"delete_{t}"
    if cat in ("KEEP_VETO", "KEEP_SYSTEM_MANAGED"):
        return f"keep_{t}"
    return f"review_{t}"          # IDLE_NO_TRAFFIC, NAT_ONLY, OUTBOUND_ONLY, REVIEW_VMSS/RECENT/REFERENCED


def _description(c: dict, days: int, lookback: int) -> str:
    typ  = "Load Balancer" if c["type"] == "LoadBalancer" else "Application Gateway"
    name = c["name"]; sku = c["sku"]; cat = c["category"]
    cur  = _currency(c)
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    recoverable = cat in RECOVERABLE_CATEGORIES

    if cat == "ORPHANED":
        base = (f"{typ} '{name}' ({sku}) has no routing rules configured — it cannot pass "
                f"traffic. Safe to delete (clutter).")
    elif cat == "NO_BACKENDS":
        base = (f"{typ} '{name}' ({sku}) has rules but every backend pool is empty (no targets). "
                f"Delete or review.")
    elif cat == "IDLE_NO_TRAFFIC":
        base = (f"{typ} '{name}' ({sku}) has rules and backends but carried zero traffic over the "
                f"last {lookback} days. Review and confirm it is not DR/standby before deleting.")
    elif cat == "NAT_ONLY":
        base = (f"{typ} '{name}' ({sku}) has no load-balancing backend targets — it exists only to "
                f"forward inbound NAT (jump-box / RDP-SSH) ports to specific instances, and carried "
                f"zero traffic over the last {lookback} days. Deleting it removes that admin-access "
                f"path; confirm nothing relies on it before deleting.")
    elif cat == "OUTBOUND_ONLY":
        base = (f"{typ} '{name}' ({sku}) has no load-balancing backend targets — it exists only to "
                f"provide outbound (SNAT) internet egress, and carried zero traffic over the last "
                f"{lookback} days. Deleting it removes that egress path; confirm no workload relies "
                f"on it before deleting.")
    elif cat == "REVIEW_VMSS":
        base = (f"{typ} '{name}' ({sku}) looks idle (was {c.get('detected_category')}) but a VM "
                f"Scale Set targets its backend pool (may be scaled to 0). Review — confirm the "
                f"scale set is decommissioned before deleting.")
    elif cat == "REVIEW_RECENT":
        base = (f"{typ} '{name}' ({sku}) looks {c.get('detected_category')} but was created or "
                f"modified very recently (or is still provisioning) — it may be mid-deployment with "
                f"backends not yet attached. Review before deleting; do not delete an active build.")
    elif cat == "REVIEW_REFERENCED":
        base = (f"{typ} '{name}' ({sku}) looks {c.get('detected_category')} by its own metrics, but "
                f"a Traffic Manager endpoint or Front Door origin points at it "
                f"({', '.join(c.get('ref_hits', [])[:3]) or 'external service'}). It may receive "
                f"traffic indirectly or be a DR / failover target — confirm it is truly unused "
                f"before deleting; not counted as recoverable.")
    elif cat == "KEEP_SYSTEM_MANAGED":
        base = (f"{typ} '{name}' ({sku}) is an AKS / platform-managed system resource (it may look "
                f"idle during node scale-to-zero). Do NOT delete it directly — it is owned by its "
                f"parent service and is removed by deleting that service.")
    elif cat == "KEEP_VETO":
        base = (f"{typ} '{name}' ({sku}) looks idle (was {c.get('detected_category')}) but a safety "
                f"veto applies ({'; '.join(c.get('vetoes', [])) or 'protected'}). "
                f"Keep / investigate — do not auto-delete.")
    else:
        base = c.get("recommendation", "")

    if recoverable:
        base += (f" It billed {monthly:.2f} {cur} over the last {days} days; deleting it would "
                 f"recover that cost." if monthly > 0
                 else " It carries no fixed charge; deleting it removes clutter.")
    elif monthly > 0:
        base += (f" It currently bills {monthly:.2f} {cur} over the last {days} days "
                 f"(not counted as recoverable until reviewed).")
    return base


def to_recommendation(c: dict, days: int, lookback: int, cost_window: str) -> dict:
    """Map one flagged LB / App Gateway to the shared recommendation shape."""
    cat = c["category"]
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    recoverable = cat in RECOVERABLE_CATEGORIES
    monthly = round(cost * 30.0 / days, 2) if recoverable else 0.0
    delete_ids = [c["resource_id"]] if cat in ("ORPHANED", "NO_BACKENDS") else []
    target_state = ("removed" if cat in ("ORPHANED", "NO_BACKENDS")
                    else "retained" if cat in ("KEEP_VETO", "KEEP_SYSTEM_MANAGED")
                    else "review")

    return {
        "subscriptionId":   c["sub_id"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["resource_id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           _action_for(c),
        "currentConfig": {
            "resourceType":     c["type"],
            "sku":              c["sku"],
            "exposure":         c["exposure"],
            "rules":            c["rules"],
            "natRules":         c["nat_rules"],
            "natPools":         c["nat_pools"],
            "outboundRules":    c["outbound_rules"],
            "backendPools":     c["backend_pools"],
            "backendMembers":   c["backend_members"],
            "operationalState": c["operational_state"],
            "provisioningState": c.get("provisioning_state", ""),
            "trafficKnown":     c.get("traffic_known", False),
            "trafficTotal":     c.get("traffic_total"),
        },
        "recommendedConfig": {
            "targetState":       target_state,
            "deleteResourceIds": delete_ids,
            "requiresReview":    True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      _description(c, days, lookback),
        "metadata": {
            "script":             SCRIPT_NAME,
            "category":           cat,
            "detectedCategory":   c.get("detected_category", cat),
            "confidence":         c["confidence"],
            "recommendationNote": c.get("recommendation", ""),
            "trafficDisplay":     c.get("traffic_display"),
            "lookbackDays":       lookback,
            "referencedBy":       c.get("ref_hits", []),
            "vetoes":             c.get("vetoes", []),
            "tagNotes":           c.get("tags_note", []),
            "resourceGroup":      c["resource_group"],
            "costWindowDays":     days,
            "costWindowSavings":  round(cost, 2),
            "annualizedSavings":  round(cost * 365.0 / days, 2) if recoverable else 0.0,
            "costWindow":         cost_window,
        },
    }


# ── Analysis (returns recommendations + category metadata) ─────────────────────

def analyze(subs: list[dict], do_lb: bool, do_agw: bool, days: int, lookback: int,
            do_lock_check: bool, strict: bool) -> tuple[list[dict], dict]:
    now = datetime.now(timezone.utc)
    start_date, end_date, cost_window = last_n_days(now, days)
    m_start = (now - timedelta(days=lookback)).strftime("%Y-%m-%dT%H:%M:%SZ")
    m_end   = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    LOG.log(f"Cost window: {start_date} -> {end_date} ({days}d) | Traffic lookback: {lookback}d")

    failed: list[dict] = []

    # ── Phase 1: discovery + config classification ───────────────────────────
    LOG.log(f"=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    resources: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s, do_lb, do_agw): s for s in subs}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                res = fut.result()
                sub_summaries.append(res)
                resources.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{s['name']}]: {exc}")
                failed.append({"subscriptionId": s["id"], "subscriptionName": s["name"],
                               "phase": "discovery", "error": str(exc)[:200]})
                if strict:
                    raise
    LOG.log(f"Phase 1 done — {len(resources)} resource(s) discovered.")

    # ── Phase 1.5: inbound references (Traffic Manager / Front Door) ──────────
    n_ref = mark_referenced(resources)
    if n_ref:
        LOG.log(f"Inbound-reference check: {n_ref} resource(s) are a Traffic Manager / Front Door target.")

    # ── Phase 2: traffic metrics (only where config can't decide) ────────────
    need_metric = [r for r in resources if r.get("needs_metric")]
    if need_metric:
        LOG.log(f"=== Phase 2: Traffic metrics — {len(need_metric)} resource(s), {lookback}d ===")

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
    for r in resources:
        r.setdefault("metrics", {})
        r.setdefault("metric_ok", False)

    # ── Phase 3: classify (config + metrics) -> flagged list ─────────────────
    flagged: list[dict] = []
    for r in resources:
        keep = classify_lb(r, lookback) if r["type"] == "LoadBalancer" else classify_appgw(r, lookback)
        r.setdefault("locks", [])
        if keep:
            _apply_referenced(r)     # a TM / Front Door target points at it -> not idle, not deletable
            _apply_recency(r, now)   # spare freshly-provisioned / in-flight resources from HIGH delete
            flagged.append(r)

    # ── Phase 4: lock veto (only flagged candidates) ─────────────────────────
    if do_lock_check and flagged:
        targets = [c for c in flagged if c["category"] != "ACTIVE"]
        LOG.log(f"=== Phase 4: Lock check — {len(targets)} candidate(s) ===")

        def fetch_lock(c: dict) -> None:
            names, _ = get_locks(c["resource_id"])
            c["locks"] = names

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            futs = {ex.submit(fetch_lock, c): c for c in targets}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception:
                    pass
        for c in targets:
            _apply_vetoes(c)

    # ── Phase 5: actual cost — ONE grouped CM call per subscription ──────────
    subs_with = sorted({c["sub_id"] for c in flagged})
    if subs_with:
        LOG.log(f"=== Phase 5: Cost fetch — {len(subs_with)} sub(s) ===")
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
                sid = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {sid[:8]}: {exc}")
                    failed.append({"subscriptionId": sid, "phase": "cost", "error": str(exc)[:200]})
                    if strict:
                        raise
        for c in flagged:
            cmap = cost_maps.get(c["sub_id"], {})
            c["cost"], c["currency"] = cmap.get(c["resource_id"].lower(), (0.0, "N/A"))
    else:
        for c in flagged:
            c["cost"], c["currency"] = 0.0, "N/A"

    # ── Build recommendations ────────────────────────────────────────────────
    recommendations = [to_recommendation(c, days, lookback, cost_window) for c in flagged]
    recommendations.sort(key=lambda r: (CONFIDENCE_ORDER.get(r["metadata"]["confidence"], 9),
                                        -(r["potentialSavings"] or 0.0)))

    n_lb  = sum(1 for c in flagged if c["type"] == "LoadBalancer")
    n_agw = sum(1 for c in flagged if c["type"] == "ApplicationGateway")
    recoverable = [c for c in flagged if (c.get("cost") or 0) > 0 and c["category"] in RECOVERABLE_CATEGORIES]
    # Per-currency rollup. NEVER sum recoverable cost across currencies — bucket by
    # currency. savingsByCurrency is authoritative; the flat estimatedMonthlySaving
    # reports the single largest currency only and sets multiCurrency.
    by_currency: dict[str, float] = defaultdict(float)
    for c in recoverable:
        cur = c.get("currency")
        if cur not in ("N/A", "", None):
            by_currency[cur] += round((c["cost"] or 0) * 30.0 / days, 2)
    savings_by_currency = {c: round(v, 2) for c, v in by_currency.items()}
    if savings_by_currency:
        currency = max(savings_by_currency, key=savings_by_currency.get)
    else:
        currency = next((c["currency"] for c in flagged if c["currency"] not in ("N/A", "")), "USD")
    total_save = savings_by_currency.get(currency, 0.0)
    multi_currency = len(savings_by_currency) > 1
    by_cat: dict[str, int] = defaultdict(int)
    for c in flagged:
        by_cat[c["category"]] += 1

    metadata = {
        "script":                 SCRIPT_NAME,
        "window":                 cost_window,
        "windowDays":             days,
        "lookbackDays":           lookback,
        "subscriptionsScanned":   len(sub_summaries),
        "loadBalancersFlagged":   n_lb,
        "appGatewaysFlagged":     n_agw,
        "recommendations":        len(recommendations),
        "recoverableCount":       len(recoverable),
        "estimatedMonthlySaving": round(total_save, 2),
        "currency":               currency,
        "multiCurrency":          multi_currency,
        "savingsByCurrency":      savings_by_currency,
        "byCategory":             dict(by_cat),
        "lockCheck":              do_lock_check,
        "strict":                 strict,
        "failedSubscriptions":    failed,
    }
    LOG.log(f"LB cleaner: {len(recommendations)} recommendation(s), "
            f"~{total_save:.2f} {currency}/mo recoverable"
            + (f" [+{len(savings_by_currency) - 1} more currency total(s) in savingsByCurrency]"
               if multi_currency else ""))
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
    """Atomic write: temp file then os.replace."""
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Emit idle/orphaned Load Balancer & Application Gateway cleanup recommendations as JSON.")
    p.add_argument("--test", action="store_true",
                   help="Run end-to-end on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--lb-only", action="store_true", help="Only scan Load Balancers.")
    p.add_argument("--appgw-only", action="store_true", help="Only scan Application Gateways.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--lookback-days", type=int, default=30,
                   help="Traffic idle window in days (default 30; capped at metric retention 90).")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-resource lock lookup (faster, but drops a safety veto).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions that are not in an active state.")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--output", default=None,
                   help="Full envelope JSON path (single category). Auto-named if omitted "
                        "and --category-json-output is not given.")
    p.add_argument("--category-json-output", default=None, metavar="PATH",
                   help="Write ONLY the category object to PATH (used by a wrapper).")
    p.add_argument("--strict", action="store_true",
                   help="Abort (non-zero exit) if any subscription fails. Default: log in metadata.")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    return p.parse_args()


def _resource_count(sub: dict, do_lb: bool, do_agw: bool) -> int:
    n = 0
    if do_lb:
        n += len(az(["network", "lb", "list"], subscription_id=sub["id"], quiet=True) or [])
    if do_agw:
        n += len(az(["network", "application-gateway", "list"], subscription_id=sub["id"], quiet=True) or [])
    return n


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


def select_subscriptions(args, subs: list[dict], do_lb: bool, do_agw: bool) -> list[dict]:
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
    subs = select_subscriptions(args, subs, do_lb, do_agw)

    recommendations, metadata = analyze(
        subs, do_lb, do_agw, args.days, lookback, not args.no_lock_check, args.strict)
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
        out = f"lb_cleanup_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
