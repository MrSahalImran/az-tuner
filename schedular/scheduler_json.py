#!/usr/bin/env python3
"""
scheduler_json.py

Finds Azure compute that can be POWER-SCHEDULED (parked during idle hours) or
switched off — VIRTUAL MACHINES (deallocate) and SQL MANAGED INSTANCES (stop) —
and emits one merged recommendation CATEGORY in the shared FinOps JSON shape, one
recommendation per resource, each tagged with its resourceType. Add a kind via the
KINDS registry. This is the Azure "enterprise scheduling" engine and follows the
SAME output contract as redis_cleaner_json.py /
sql_cleaner_json.py / lb_cleaner_json.py:
  * produces JSON only (no Excel),
  * rolling LAST-30-DAYS cost window from the run date (via --days); metric
    lookback default 30d (via --lookback-days), capped at platform retention,
  * supports --category-json-output for a combining wrapper,
  * tracks per-subscription failures in category metadata (use --strict to abort),
  * region emitted as the ARM code (e.g. "eastus"); `action` is a top-level field.

CATEGORY
--------
  factorKey = "scheduler_compute"   (VMs + SQL MIs, tagged by resourceType)

KINDS (select with --kinds vm,mi)
---------------------------------
  vm : Microsoft.Compute/virtualMachines
         CPU = "Percentage CPU"; activity guard = Network In+Out MB;
         action = deallocate/start; cost = full VM compute.
  mi : Microsoft.Sql/managedInstances  (native stop/start)
         CPU = "avg_cpu_percent"; activity guard = io_requests/sec;
         action = stop/start; cost = compute+license meters ONLY (stopping does
         not save storage/backup, nor reserved/AHB compute).

WHAT THIS DOES (and does NOT do)
--------------------------------
  This is a SCHEDULING engine only — it never recommends resizing/rightsizing
  (that is a separate, orthogonal lever). Scheduling shrinks the *hours a resource
  runs*; it does not change its size. Savings here are therefore purely the fraction
  of the 168-hour week the resource would be powered off.

THE SIGNAL (reverse-engineered from Vega's scheduling output)
-------------------------------------------------------------
  A VM's hourly `Percentage CPU` (Azure Monitor, PT1H Maximum) is bucketed — in
  the VM region's LOCAL timezone — into three windows:

    business : Mon-Fri  06:00-19:00   (never parked; ignored by the classifier)
    evening  : Mon-Fri  19:00-06:00   (weekday nights)
    weekend  : Sat + Sun  all day

  Two CPU cutoffs drive everything: 5% and 25% (peak per window). Let
  E = evening peak CPU, W = weekend peak CPU:

    E <= 5  and W <= 5   -> DEALLOCATE (idle nights AND weekends -> off 24/7)
    E <= 25 and W <= 25  -> schedule NIGHTS & WEEKENDS
    W <= 25 (E > 25)     -> schedule WEEKENDS       (busy weeknights, idle weekends)
    E <= 25 (W > 25)     -> schedule EVENINGS        (busy weekends, idle weeknights)
    both > 25            -> nothing (not emitted)

NETWORK GUARD
-------------
  VMs have no "request count" metric (that is app-layer). To avoid parking a
  low-CPU-but-still-serving box (file server, log forwarder), each window must ALSO
  be quiet on the wire: peak hourly (Network In + Out) below --net-guard-mb. A
  window that is CPU-idle but network-busy is treated as NOT parkable, which can
  downgrade the recommendation (e.g. N&W -> evenings-only) or drop it entirely.
  The blocking window is recorded in metadata.

CONFIDENCE
----------
  Classification uses peak CPU (matches Vega). P95 CPU per window is computed
  client-side (Azure Monitor exposes no percentile aggregation) and used only to
  set confidence: a parked window whose P95 is also well under its cutoff is HIGH;
  a window riding near the cutoff is downgraded.

GUARDRAILS (excluded, never recommended): NO_DATA, INSUFFICIENT_HISTORY,
ALREADY_DEALLOCATED, METRICS_ERROR — surfaced as counts in category metadata.
Protective/IaC/always-on tags downgrade a candidate to a REVIEW veto rather than
an automated schedule.

USAGE
-----
  AZURE_CONFIG_DIR=~/.eptura az login
  python3 scheduler_json.py --config-dir ~/.eptura                     # envelope JSON
  python3 scheduler_json.py --test
  python3 scheduler_json.py --category-json-output scheduler.json       # category only (wrapper)
"""

import argparse
import json
import os
import random
import subprocess
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover  (Python < 3.9)
    ZoneInfo = None  # type: ignore

# ── Category identity ─────────────────────────────────────────────────────────
# One merged category covers every schedulable compute kind (VMs + SQL Managed
# Instances); each recommendation is tagged with its resourceType.
FACTOR_KEY = "scheduler_compute"
SCRIPT_NAME = "scheduler_json.py"

# ── Concurrency knobs ─────────────────────────────────────────────────────────
MAX_METRIC_WORKERS = 10   # parallel Azure Monitor metric fetches
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM  = 20       # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM     = 4        # Cost Management: 4 calls/min/subscription (Azure hard limit)
MAX_COST_PAGES = 50       # nextLink paging backstop (50 * 5000 rows) — avoids a loop
COST_ID_CHUNK  = 50       # candidate ResourceIds per Cost Management In-filter query
MONITOR_RPM    = 240      # be gentle on the Monitor data plane
MAX_RETRIES    = 6
RETRY_BASE_SEC = 15.0

# ── Metric / window knobs ─────────────────────────────────────────────────────
METRIC_RETENTION_DAYS = 90    # platform-metric retention ceiling
MIN_HISTORY_DAYS      = 7      # need at least this many distinct days to judge
# Hourly reads: Azure Monitor silently truncates long fine-grain windows, so read
# in <=CHUNK-day segments and merge (dedup by timestamp). 10d * 24h = 240 points.
HOURLY_CHUNK_DAYS = 10
MIN_WINDOW_POINTS = 3         # a window needs >= this many hourly points to be judged

# VM metrics: CPU peak drives classification; network is the activity guard.
CPU_METRIC = "Percentage CPU"
NET_IN_METRIC = "Network In Total"    # bytes/hour with aggregation Total
NET_OUT_METRIC = "Network Out Total"

# SQL Managed Instance metrics: avg_cpu_percent (peak drives classification) and
# io_requests (the activity guard — MI has no network/connection metric at the
# instance level, so peak I/O request rate is the "is it running queries" signal).
MI_CPU_METRIC = "avg_cpu_percent"
MI_IO_METRIC  = "io_requests"

# CPU cutoffs (peak %, per window) — the two thresholds Vega keys on.
SHUTDOWN_PCT = 5.0
SCHEDULE_PCT = 25.0

# Business day boundaries (local time). Evening = the complement on weekdays.
BUSINESS_START_HOUR = 6       # 06:00
BUSINESS_END_HOUR   = 19      # 19:00  (=> evening is 19:00-06:00, matches "7PM-6AM")

# Default activity guards (peak hourly value above which a window is "still busy").
DEFAULT_NET_GUARD_MB = 200.0    # VM: peak hourly Network In+Out MB
DEFAULT_MI_IO_GUARD  = 50.0     # MI: peak io_requests/sec in the hour (heuristic; tune)

# Tags that mean "never auto-schedule" (hard veto -> review) and IaC (note only).
PROTECT_TAG_TOKENS = {
    "do-not-schedule", "donotschedule", "no-schedule", "noschedule",
    "24x7", "24-7", "always-on", "alwayson", "keep-running", "keeprunning",
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover", "prod-critical",
}
IAC_TAG_TOKENS = {"terraform", "bicep", "pulumi", "iac", "managed-by", "managedby", "arm-template"}
NOTE_TAG_KEYS = {"owner", "team", "costcenter", "cost-center", "env", "environment", "schedule"}

# Subscription states that still run/bill resources.
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}

_AZURE_CONFIG_DIR: str | None = None


# ── Region -> IANA timezone (per-subscription/region bucketing) ────────────────
# Business/evening/weekend are local concepts; Azure timestamps are UTC. Map each
# ARM region code to the timezone its working hours follow. Unknown -> UTC (logged).
REGION_TZ = {
    # North America
    "eastus": "America/New_York", "eastus2": "America/New_York",
    "eastus3": "America/New_York", "centralus": "America/Chicago",
    "southcentralus": "America/Chicago", "northcentralus": "America/Chicago",
    "westcentralus": "America/Denver", "westus": "America/Los_Angeles",
    "westus2": "America/Los_Angeles", "westus3": "America/Phoenix",
    "canadacentral": "America/Toronto", "canadaeast": "America/Toronto",
    "mexicocentral": "America/Mexico_City",
    # South America
    "brazilsouth": "America/Sao_Paulo", "brazilsoutheast": "America/Sao_Paulo",
    # Europe
    "northeurope": "Europe/Dublin", "westeurope": "Europe/Amsterdam",
    "uksouth": "Europe/London", "ukwest": "Europe/London",
    "francecentral": "Europe/Paris", "francesouth": "Europe/Paris",
    "germanywestcentral": "Europe/Berlin", "germanynorth": "Europe/Berlin",
    "switzerlandnorth": "Europe/Zurich", "switzerlandwest": "Europe/Zurich",
    "norwayeast": "Europe/Oslo", "norwaywest": "Europe/Oslo",
    "swedencentral": "Europe/Stockholm", "polandcentral": "Europe/Warsaw",
    "italynorth": "Europe/Rome", "spaincentral": "Europe/Madrid",
    # Middle East / Africa
    "uaenorth": "Asia/Dubai", "uaecentral": "Asia/Dubai",
    "qatarcentral": "Asia/Qatar", "israelcentral": "Asia/Jerusalem",
    "southafricanorth": "Africa/Johannesburg", "southafricawest": "Africa/Johannesburg",
    # Asia Pacific
    "southeastasia": "Asia/Singapore", "eastasia": "Asia/Hong_Kong",
    "centralindia": "Asia/Kolkata", "southindia": "Asia/Kolkata",
    "westindia": "Asia/Kolkata", "jioindiawest": "Asia/Kolkata",
    "japaneast": "Asia/Tokyo", "japanwest": "Asia/Tokyo",
    "koreacentral": "Asia/Seoul", "koreasouth": "Asia/Seoul",
    "australiaeast": "Australia/Sydney", "australiasoutheast": "Australia/Sydney",
    "australiacentral": "Australia/Canberra", "australiacentral2": "Australia/Canberra",
    "indonesiacentral": "Asia/Jakarta", "newzealandnorth": "Pacific/Auckland",
}


def region_timezone(region: str):
    """Return a tzinfo for an ARM region code (UTC fallback). None if zoneinfo absent."""
    if ZoneInfo is None:
        return timezone.utc
    name = REGION_TZ.get((region or "").lower())
    if not name:
        return timezone.utc
    try:
        return ZoneInfo(name)
    except Exception:
        return timezone.utc


def region_tz_name(region: str) -> str:
    return REGION_TZ.get((region or "").lower(), "UTC")


def _az_env() -> dict[str, str] | None:
    if not _AZURE_CONFIG_DIR:
        return None
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = _AZURE_CONFIG_DIR
    return env


class ProgressLogger:
    """Thread-safe stderr progress logger (stdout stays clean for JSON consumers)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._t0 = time.monotonic()

    def log(self, msg: str) -> None:
        with self._lock:
            print(f"[{time.monotonic() - self._t0:7.1f}s] {msg}", file=sys.stderr, flush=True)


LOG = ProgressLogger()


class TokenBucket:
    def __init__(self, rate_per_sec: float, burst: float | None = None) -> None:
        self._rate = rate_per_sec
        self._cap = burst if burst is not None else rate_per_sec
        self._tokens = self._cap
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                self._tokens = min(self._cap, self._tokens + (now - self._last) * self._rate)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait = (1.0 - self._tokens) / self._rate
            time.sleep(wait + random.uniform(0.0, 0.5))


_cm_global_limiter = TokenBucket(rate_per_sec=CM_TENANT_RPM / 60, burst=2)
_monitor_limiter   = TokenBucket(rate_per_sec=MONITOR_RPM / 60, burst=20)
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
       is_cm: bool = False, is_monitor: bool = False, quiet: bool = False) -> Any:
    """Run az with backoff retry on throttling. Honours the relevant rate limiter."""
    def _throttle_gate():
        if is_cm:
            _cm_global_limiter.acquire()
            if subscription_id:
                _sub_cm_limiter(subscription_id).acquire()
        elif is_monitor:
            _monitor_limiter.acquire()

    _throttle_gate()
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
        _throttle_gate()

    LOG.log(f"  ERROR: gave up after {MAX_RETRIES} retries — {args[:3]}")
    return None


# ── Auth / session / extensions ───────────────────────────────────────────────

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


def ensure_graph_extension() -> None:
    """Resource Graph discovery needs the 'resource-graph' az extension."""
    shown, _ = _run_az(["extension", "show", "--name", "resource-graph"])
    if shown:
        return
    LOG.log("Installing az extension 'resource-graph' …")
    subprocess.run(["az", "extension", "add", "--name", "resource-graph", "--only-show-errors"],
                   env=_az_env(), capture_output=True, text=True)


def get_subscriptions(include_disabled: bool = False) -> list[dict]:
    result = az(["account", "list", "--all"]) or []
    if include_disabled:
        return result
    return [s for s in result if s.get("state") in ACTIVE_SUB_STATES]


def load_subs_file(path: str) -> list[str]:
    """Read subscription IDs from a --subs-file for MAV-scoped runs. One ID per
    line; blank lines and #-comments ignored; inline '<id>  # name' comments
    stripped. Returns lower-cased IDs (dedup, order-preserving)."""
    ids: list[str] = []
    seen: set[str] = set()
    with open(os.path.expanduser(path), encoding="utf-8") as f:
        for line in f:
            token = line.split("#", 1)[0].strip().lower()
            if token and token not in seen:
                seen.add(token)
                ids.append(token)
    return ids


# ── Discovery (Resource Graph: paged, tenant-wide) ────────────────────────────

# powerState comes from the instance view, which Resource Graph surfaces under
# properties.extended. It may be absent (best-effort); a truly-off VM also shows
# no recent CPU data, so the metric coverage check is the real backstop.
VM_QUERY = """
resources
| where type =~ 'microsoft.compute/virtualmachines'
| project id, name, subscriptionId, resourceGroup, location,
          vmSize = tostring(properties.hardwareProfile.vmSize),
          osType = tostring(properties.storageProfile.osDisk.osType),
          powerState = tostring(properties.extended.instanceView.powerState.code),
          tags
"""


def graph_all(query: str) -> list[dict]:
    """Page through a Resource Graph query and return every row."""
    rows: list[dict] = []
    skip: str | None = None
    while True:
        args = ["graph", "query", "--first", "1000", "-q", query]
        if skip:
            args += ["--skip-token", skip]
        res = az(args)
        if not res:
            break
        rows.extend(res.get("data", []))
        skip = res.get("skip_token")
        if not skip:
            break
    return rows


def discover_vms() -> list[dict]:
    return graph_all(VM_QUERY)


# SQL Managed Instance. `state` is Ready / Stopped / Starting / … — a Stopped MI is
# the "already off" analog of a deallocated VM. MI supports native stop/start.
MI_QUERY = """
resources
| where type =~ 'microsoft.sql/managedinstances'
| project id, name, subscriptionId, resourceGroup, location,
          skuName = tostring(sku.name),
          tier = tostring(sku.tier),
          vCores = toint(properties.vCores),
          state = tostring(properties.state),
          tags
"""


def discover_mis() -> list[dict]:
    rows = graph_all(MI_QUERY)
    for r in rows:
        # A friendly size label for output, e.g. "GP_Gen5 4vCore".
        sku = r.get("skuName") or r.get("tier") or "MI"
        vc = r.get("vCores")
        r["miSize"] = f"{sku} {vc}vCore" if vc else sku
    return rows


# ── Metrics: hourly CPU (Maximum) + network (Total), chunked & merged ──────────

def _parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def _fetch_hourly(resource_id: str, sub_id: str, start_iso: str, end_iso: str,
                  metrics: list[str], aggregations: list[str]) -> dict | None:
    """{metricName: {timeStamp: point}} for the given metrics over the window.
    None on error. Requesting a metric the resource does not expose errors the whole
    call, so `metrics`/`aggregations` are chosen per resource kind by the caller."""
    start, end = _parse_iso(start_iso), _parse_iso(end_iso)
    merged: dict[str, dict[str, dict]] = {}

    seg_start = start
    while seg_start < end:
        seg_end = min(seg_start + timedelta(days=HOURLY_CHUNK_DAYS), end)
        res = az(
            ["monitor", "metrics", "list",
             "--resource", resource_id,
             "--metrics", *metrics,
             "--start-time", seg_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "--end-time", seg_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "--interval", "PT1H",
             "--aggregation", *aggregations],
            subscription_id=sub_id, is_monitor=True, quiet=True,
        )
        # A dropped chunk would undercount activity (false idle), so any chunk
        # error invalidates the whole read.
        if not res or "value" not in res:
            return None
        for m in res.get("value", []):
            name = (m.get("name") or {}).get("value")
            if not name:
                continue
            bucket = merged.setdefault(name, {})
            ts_list = m.get("timeseries") or []
            for pt in (ts_list[0].get("data") or []) if ts_list else []:
                stamp = pt.get("timeStamp")
                if stamp is not None:
                    bucket[stamp] = pt
        seg_start = seg_end

    return merged or None


def _percentile(values: list[float], pct: float) -> float:
    """Linear-interpolation percentile over a value list (empty -> 0.0)."""
    if not values:
        return 0.0
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    rank = (pct / 100.0) * (len(s) - 1)
    lo = int(rank)
    frac = rank - lo
    if lo + 1 >= len(s):
        return s[-1]
    return s[lo] + (s[lo + 1] - s[lo]) * frac


def _classify_window(local_dt: datetime) -> str:
    """business | evening | weekend for a LOCAL-time datetime."""
    if local_dt.weekday() >= 5:            # Sat=5, Sun=6
        return "weekend"
    if BUSINESS_START_HOUR <= local_dt.hour < BUSINESS_END_HOUR:
        return "business"
    return "evening"


# ── Per-kind activity signals (the guard: "is the resource still doing work?") ──

def _vm_activity(stamp: str, merged: dict) -> float:
    """VM: hourly Network In+Out, in MB."""
    nin  = ((merged.get(NET_IN_METRIC) or {}).get(stamp) or {}).get("total") or 0.0
    nout = ((merged.get(NET_OUT_METRIC) or {}).get(stamp) or {}).get("total") or 0.0
    return (float(nin) + float(nout)) / 1_000_000.0


def _mi_activity(stamp: str, merged: dict) -> float:
    """SQL MI: peak io_requests/sec in the hour."""
    return float(((merged.get(MI_IO_METRIC) or {}).get(stamp) or {}).get("maximum") or 0.0)


def bucket_signals(merged: dict, tz, cpu_metric: str, activity_fn) -> dict:
    """Bucket hourly CPU peaks + a per-kind activity value into the three windows.
    Returns per-window {points, cpu_peak, cpu_p95, act_peak}."""
    cpu_pts = (merged.get(cpu_metric, {}) or {})

    windows = {w: {"cpu": [], "act": []} for w in ("business", "evening", "weekend")}
    days_seen: set[str] = set()

    for stamp, pt in cpu_pts.items():
        cpu = pt.get("maximum")
        if cpu is None:
            continue
        try:
            dt_utc = _parse_iso(stamp)
        except ValueError:
            continue
        local = dt_utc.astimezone(tz)
        w = _classify_window(local)
        windows[w]["cpu"].append(float(cpu))
        days_seen.add(local.strftime("%Y-%m-%d"))
        windows[w]["act"].append(activity_fn(stamp, merged))

    stats = {"days": len(days_seen), "coverage": len(cpu_pts)}
    for w, d in windows.items():
        stats[w] = {
            "points":  len(d["cpu"]),
            "cpu_peak": round(max(d["cpu"]), 2) if d["cpu"] else None,
            "cpu_p95":  round(_percentile(d["cpu"], 95), 2) if d["cpu"] else None,
            "act_peak": round(max(d["act"]), 2) if d["act"] else None,
        }
    return stats


# ── Classification ────────────────────────────────────────────────────────────

# on/off hours per week, derived from the window boundaries (self-consistent).
_WEEKDAY_BUSINESS_H = BUSINESS_END_HOUR - BUSINESS_START_HOUR      # 13
_WEEKDAY_EVENING_H  = 24 - _WEEKDAY_BUSINESS_H                      # 11
BUSINESS_HRS = _WEEKDAY_BUSINESS_H * 5                              # 65
EVENING_HRS  = _WEEKDAY_EVENING_H * 5                               # 55
WEEKEND_HRS  = 24 * 2                                               # 48
WEEK_HRS     = 168

SCHEDULE_SAVINGS_RATE = {
    "DEALLOCATE_24X7":     1.0,
    "NIGHTS_AND_WEEKENDS": round((EVENING_HRS + WEEKEND_HRS) / WEEK_HRS, 4),  # 0.6131
    "WEEKENDS":            round(WEEKEND_HRS / WEEK_HRS, 4),                   # 0.2857
    "EVENINGS":            round(EVENING_HRS / WEEK_HRS, 4),                   # 0.3274
}

SCHEDULE_LABEL = {
    "DEALLOCATE_24X7":     "Idle nights & weekends (peak CPU <= 5%) — deallocate / power off",
    "NIGHTS_AND_WEEKENDS": "Evening & weekend peak CPU <= 25% — schedule off nights & weekends",
    "WEEKENDS":            "Weekend peak CPU <= 25% — schedule off on weekends",
    "EVENINGS":            "Evening peak CPU <= 25% — schedule off 7PM-6AM weekdays",
}


def _window_parkable(win: dict, guard: float, cutoff: float) -> tuple[bool, str | None]:
    """A window is parkable if it has enough data, is CPU-idle, and activity-quiet
    (network for VMs, I/O for MIs). Returns (parkable, block_reason)."""
    if win["points"] < MIN_WINDOW_POINTS or win["cpu_peak"] is None:
        return False, "insufficient_window_data"
    if win["cpu_peak"] > cutoff:
        return False, "cpu_above_cutoff"
    if win["act_peak"] is not None and win["act_peak"] > guard:
        return False, "activity_active"
    return True, None


def classify(stats: dict, guard: float, min_history_days: int) -> dict:
    """Return {status, schedule, confidence, reason, blocks}."""
    if stats["coverage"] == 0:
        return {"status": "NO_DATA", "reason": "no CPU datapoints in window"}
    if stats["days"] < min_history_days:
        return {"status": "INSUFFICIENT_HISTORY",
                "reason": f"only {stats['days']}d of history (< {min_history_days}d)"}

    ev, wk = stats["evening"], stats["weekend"]
    blocks: dict[str, str] = {}

    ev_park, ev_blk = _window_parkable(ev, guard, SCHEDULE_PCT)
    wk_park, wk_blk = _window_parkable(wk, guard, SCHEDULE_PCT)
    if ev_blk:
        blocks["evening"] = ev_blk
    if wk_blk:
        blocks["weekend"] = wk_blk

    # DEALLOCATE/STOP needs BOTH windows dead (<=5%) and activity-quiet.
    ev_dead = _window_parkable(ev, guard, SHUTDOWN_PCT)[0]
    wk_dead = _window_parkable(wk, guard, SHUTDOWN_PCT)[0]

    if ev_dead and wk_dead:
        status, schedule = "DEALLOCATE", "DEALLOCATE_24X7"
    elif ev_park and wk_park:
        status, schedule = "SCHEDULE", "NIGHTS_AND_WEEKENDS"
    elif wk_park:
        status, schedule = "SCHEDULE", "WEEKENDS"
    elif ev_park:
        status, schedule = "SCHEDULE", "EVENINGS"
    else:
        return {"status": "ACTIVE", "reason": "no parkable window", "blocks": blocks}

    # Confidence: peak decided it; P95 corroborates. Parked window(s) with P95 well
    # under the cutoff -> HIGH; riding the cutoff -> downgrade.
    parked = []
    if schedule in ("DEALLOCATE_24X7", "NIGHTS_AND_WEEKENDS", "EVENINGS"):
        parked.append(ev)
    if schedule in ("DEALLOCATE_24X7", "NIGHTS_AND_WEEKENDS", "WEEKENDS"):
        parked.append(wk)
    cutoff = SHUTDOWN_PCT if schedule == "DEALLOCATE_24X7" else SCHEDULE_PCT
    worst_p95 = max((w["cpu_p95"] or 0.0) for w in parked) if parked else 0.0

    if schedule == "DEALLOCATE_24X7":
        confidence = "HIGH" if worst_p95 <= cutoff else "MEDIUM"
    elif schedule == "NIGHTS_AND_WEEKENDS":
        confidence = "HIGH" if worst_p95 <= cutoff * 0.6 else "MEDIUM"
    else:
        confidence = "MEDIUM" if worst_p95 <= cutoff * 0.6 else "LOW"

    return {"status": status, "schedule": schedule, "confidence": confidence,
            "reason": SCHEDULE_LABEL[schedule], "blocks": blocks, "worst_p95": worst_p95}


# ── Tags / vetoes ─────────────────────────────────────────────────────────────

def _norm_tokens(text: str) -> set[str]:
    return {t for t in (text or "").lower().replace("_", "-").replace(" ", "-").split("-") if t}


def tag_vetoes(vm: dict) -> tuple[list[str], list[str]]:
    vetoes: list[str] = []
    notes: list[str] = []
    tags = vm.get("tags") or {}
    if not isinstance(tags, dict):
        return vetoes, notes
    for k, v in tags.items():
        kl = (k or "").lower()
        combined = f"{kl}-{str(v).lower()}"
        toks = _norm_tokens(combined)
        if toks & PROTECT_TAG_TOKENS:
            vetoes.append(f"protective tag ({k}={v})")
        if toks & IAC_TAG_TOKENS or kl in IAC_TAG_TOKENS:
            notes.append(f"IaC-managed ({k}={v}) — change via code, not the portal")
        if kl in NOTE_TAG_KEYS:
            notes.append(f"{k}={v}")
    return vetoes, notes


# ── Cost (Cost Management: scoped to the candidate VM IDs) ────────────────────

def _cost_query(sub_id: str, body: dict, out: dict[str, tuple[float, str]]) -> None:
    """Run one Cost Management query, following nextLink, merging rows into `out`.
    (nextLink paging is a backstop — with a scoped ResourceId filter a single page
    is the norm — but it costs nothing to keep and guards a pathological response.)"""
    url = (f"https://management.azure.com/subscriptions/{sub_id}"
           "/providers/Microsoft.CostManagement/query?api-version=2023-11-01")
    pages = 0
    while url and pages < MAX_COST_PAGES:
        result = az(
            ["rest", "--method", "POST", "--url", url, "--body", json.dumps(body)],
            subscription_id=sub_id, is_cm=True,
        )
        if not result:
            break
        props = result.get("properties", {})
        rows = props.get("rows", []) or []
        cols = [c["name"] for c in props.get("columns", [])]
        if rows and cols and "ResourceId" in cols:
            ci = cols.index("Cost") if "Cost" in cols else 0
            ri = cols.index("ResourceId")
            ui = cols.index("Currency") if "Currency" in cols else None
            for row in rows:
                rid = str(row[ri]).lower()
                if not rid:
                    continue
                cost = round(float(row[ci]), 4)
                cur = str(row[ui]) if ui is not None else "N/A"
                if rid in out:
                    out[rid] = (round(out[rid][0] + cost, 4), cur)
                else:
                    out[rid] = (cost, cur)
        pages += 1
        url = props.get("nextLink")     # next page ($skiptoken embedded) or None
    if url and pages >= MAX_COST_PAGES:
        LOG.log(f"  WARN: cost paging hit the {MAX_COST_PAGES}-page cap for {sub_id[:8]}.")


def get_sub_cost_map(sub_id: str, cm_start: str, cm_end: str,
                     resource_ids: list[str]) -> dict[str, tuple[float, str]]:
    """{vm_resource_id_lower: (compute_cost, currency)} for ONLY the given VM IDs.

    We SCOPE the query to the candidate resource IDs rather than pulling the whole
    subscription's VM cost history. That history can be enormous — a DevOps/Databricks
    subscription racks up tens of thousands of ephemeral VM cost rows (transient
    cluster nodes created and destroyed per job), which blow past the 5000-row page
    cap and waste dozens of throttled calls to fetch data we never use. Filtering by
    ResourceId returns exactly the handful we price (one page, case-insensitive match),
    and since we ask only for VM IDs, disk/IP costs are naturally excluded."""
    out: dict[str, tuple[float, str]] = {}
    ids = [r for r in resource_ids if r]
    for i in range(0, len(ids), COST_ID_CHUNK):
        chunk = ids[i:i + COST_ID_CHUNK]
        body = {
            "type": "ActualCost",
            "timeframe": "Custom",
            "timePeriod": {"from": f"{cm_start}T00:00:00Z", "to": f"{cm_end}T23:59:59Z"},
            "dataset": {
                "granularity": "None",
                "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
                "grouping": [{"type": "Dimension", "name": "ResourceId"}],
                "filter": {"dimensions": {
                    "name": "ResourceId", "operator": "In", "values": chunk,
                }},
            },
        }
        _cost_query(sub_id, body, out)
    return out


def get_mi_cost_map(sub_id: str, cm_start: str, cm_end: str,
                    resource_ids: list[str]) -> dict[str, tuple[float, str]]:
    """{mi_resource_id_lower: (compute_cost, currency)} for the given MI IDs.

    Stopping a Managed Instance halts only the per-running-hour COMPUTE (vCore) and
    SQL LICENSE meters. It does NOT save: storage/backup (keep billing), Microsoft
    Defender / misc add-ons, or reserved-capacity/AHB (whose compute meter already
    reads ~$0 — the reservation isn't refunded by stopping). So we group by
    (ResourceId, MeterSubCategory) and KEEP ONLY compute/license meters — a whitelist,
    because a blacklist would wrongly count Defender and other non-saveable line items."""
    out: dict[str, tuple[float, str]] = {}
    ids = [r for r in resource_ids if r]
    for i in range(0, len(ids), COST_ID_CHUNK):
        chunk = ids[i:i + COST_ID_CHUNK]
        body = {
            "type": "ActualCost",
            "timeframe": "Custom",
            "timePeriod": {"from": f"{cm_start}T00:00:00Z", "to": f"{cm_end}T23:59:59Z"},
            "dataset": {
                "granularity": "None",
                "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
                "grouping": [{"type": "Dimension", "name": "ResourceId"},
                             {"type": "Dimension", "name": "MeterSubCategory"}],
                "filter": {"dimensions": {
                    "name": "ResourceId", "operator": "In", "values": chunk,
                }},
            },
        }
        url = (f"https://management.azure.com/subscriptions/{sub_id}"
               "/providers/Microsoft.CostManagement/query?api-version=2023-11-01")
        pages = 0
        while url and pages < MAX_COST_PAGES:
            result = az(["rest", "--method", "POST", "--url", url, "--body", json.dumps(body)],
                        subscription_id=sub_id, is_cm=True)
            if not result:
                break
            props = result.get("properties", {})
            rows = props.get("rows", []) or []
            cols = [c["name"] for c in props.get("columns", [])]
            if rows and "ResourceId" in cols:
                ci = cols.index("Cost") if "Cost" in cols else 0
                ri = cols.index("ResourceId")
                si = cols.index("MeterSubCategory") if "MeterSubCategory" in cols else None
                ui = cols.index("Currency") if "Currency" in cols else None
                for row in rows:
                    rid = str(row[ri]).lower()
                    if not rid:
                        continue
                    subcat = str(row[si]).lower() if si is not None else ""
                    # Keep ONLY the stop-saveable compute/license meters. (If the
                    # MeterSubCategory column is absent, keep the row rather than
                    # silently zeroing everything.)
                    if si is not None and not any(t in subcat for t in ("compute", "license", "vcore")):
                        continue
                    cost = round(float(row[ci]), 4)
                    cur = str(row[ui]) if ui is not None else "N/A"
                    prev = out.get(rid)
                    out[rid] = (round(prev[0] + cost, 4), cur) if prev else (cost, cur)
            pages += 1
            url = props.get("nextLink")
    return out


def lookup_cost(cmap: dict[str, tuple[float, str]], resource_id: str) -> tuple[float, str]:
    return cmap.get(resource_id.lower(), (0.0, "N/A"))


# ── Helpers ───────────────────────────────────────────────────────────────────

def _arm_region(region: str) -> str:
    return "".join((region or "").split()).lower()


def last_n_days(now: datetime, days: int) -> tuple[str, str, str, str, str]:
    start = now - timedelta(days=days)
    return (
        start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        start.strftime("%Y-%m-%d"),
        now.strftime("%Y-%m-%d"),
        f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})",
    )


CONFIDENCE_ORDER = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}


def _schedule_calendar(schedule: str, tz_name: str) -> dict:
    if schedule == "DEALLOCATE_24X7":
        return {"type": schedule, "powerOff": "always", "powerOn": "manual",
                "timezone": tz_name}
    b_on = f"{BUSINESS_START_HOUR:02d}:00"
    b_off = f"{BUSINESS_END_HOUR:02d}:00"
    if schedule == "NIGHTS_AND_WEEKENDS":
        return {"type": schedule, "powerOn": f"Mon-Fri {b_on}", "powerOff": f"Mon-Fri {b_off}",
                "weekend": "off all weekend", "timezone": tz_name}
    if schedule == "WEEKENDS":
        return {"type": schedule, "powerOff": "Sat 00:00", "powerOn": "Mon 00:00",
                "timezone": tz_name}
    return {"type": schedule, "powerOn": f"Mon-Fri {b_on}", "powerOff": f"Mon-Fri {b_off}",
            "weekend": "stays on", "timezone": tz_name}


# ── Recommendation mapping ────────────────────────────────────────────────────

def to_recommendation(item: dict, kind: dict, days: int, lookback: int, window: str) -> dict:
    cls = item["cls"]
    stats = item["stats"]
    schedule = cls["schedule"]
    tz_name = region_tz_name(item["location"])
    vetoes = item.get("vetoes", [])
    cur = item.get("currency") or "N/A"
    cost = item.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    rate = SCHEDULE_SAVINGS_RATE[schedule]
    savings = round(monthly * rate, 2)

    size = item.get(kind["sizeField"])
    unit = kind["activityUnit"]
    is_stop = schedule == "DEALLOCATE_24X7"
    if vetoes:
        action = kind["actionReview"]
    elif is_stop:
        action = kind["actionStop"]
    else:
        action = kind["actionSchedule"]

    ev, wk = stats["evening"], stats["weekend"]
    verb = kind["stopVerb"] if is_stop else "Schedule"
    base = (f"{kind['noun']} '{item['name']}' ({size or '?'}) — {SCHEDULE_LABEL[schedule]}. "
            f"Evening peak CPU {ev['cpu_peak']}% (P95 {ev['cpu_p95']}%), "
            f"weekend peak CPU {wk['cpu_peak']}% (P95 {wk['cpu_p95']}%) over the last {lookback} days.")
    if cls.get("blocks"):
        blocked = ", ".join(f"{w}: {r}" for w, r in cls["blocks"].items())
        base += f" NOTE: window(s) held out by the activity guard — {blocked}."
    if monthly > 0:
        base += (f" {verb} to save ~{savings:.2f} {cur}/month "
                 f"({int(round(rate*100))}% of {monthly:.2f} compute).")
    if is_stop:
        base += kind["stopNote"]
    if vetoes:
        base += f" SAFETY VETO ({'; '.join(vetoes)}) — review, do not auto-apply."

    def _win(w: dict) -> dict:
        return {"peakCpuPct": w["cpu_peak"], "p95CpuPct": w["cpu_p95"],
                "peakActivity": w["act_peak"], "activityUnit": unit,
                "hourlyPoints": w["points"]}

    return {
        "subscriptionId":   item["subscriptionId"],
        "subscriptionName": item["sub_name"],
        "resourceId":       item["id"],
        "resourceName":     item["name"],
        "region":           _arm_region(item["location"]),
        "action":           action,
        "currentConfig": {
            "resourceType": kind["label"],
            "size":         size,
            "state":        item.get(kind["stateField"]) or "unknown",
            "timezone":     tz_name,
            "runsToday":    "24x7",
            "windows": {
                "evening":  _win(ev),
                "weekend":  _win(wk),
                "business": {"peakCpuPct": stats["business"]["cpu_peak"],
                             "p95CpuPct": stats["business"]["cpu_p95"],
                             "hourlyPoints": stats["business"]["points"]},
            },
        },
        "recommendedConfig": {
            "targetState": "review" if vetoes else (kind["stopState"] if is_stop else "scheduled"),
            "schedule":    _schedule_calendar(schedule, tz_name),
            "parkedHoursPerWeek":  WEEK_HRS if is_stop else int(round(rate * WEEK_HRS)),
            "runningHoursPerWeek": 0 if is_stop else int(round((1 - rate) * WEEK_HRS)),
            "requiresReview": bool(vetoes),
        },
        "potentialSavings": savings,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":              SCRIPT_NAME,
            "category":            cls["status"],           # SCHEDULE | DEALLOCATE
            "scheduleType":        schedule,
            "confidence":          cls["confidence"],
            "resourceType":        kind["label"],
            "productCategory":     kind["productCategory"],
            "size":                size,
            "resourceGroup":       item.get("resourceGroup"),
            "timezone":            tz_name,
            "savingsRate":         rate,
            "eveningPeakCpuPct":   ev["cpu_peak"],
            "eveningP95CpuPct":    ev["cpu_p95"],
            "weekendPeakCpuPct":   wk["cpu_peak"],
            "weekendP95CpuPct":    wk["cpu_p95"],
            "activityGuardBlocks": cls.get("blocks", {}),
            "activityUnit":        unit,
            "hourlyCoverage":      stats["coverage"],
            "historyDays":         stats["days"],
            "lookbackDays":        lookback,
            "classificationReason": cls.get("reason", ""),
            "vetoes":              vetoes,
            "tagNotes":            item.get("tag_notes", []),
            "costWindowDays":      days,
            "monthlyComputeCost":  monthly,
            "annualizedSavings":   round(savings * 12.0, 2),
            "costWindow":          window,
        },
    }


# ── Resource-kind registry (VM + SQL Managed Instance share one classifier) ────
KINDS: dict[str, dict] = {
    "vm": {
        "label": "VirtualMachine", "noun": "VM", "productCategory": "Virtual Machine Usage",
        "discover": discover_vms, "sizeField": "vmSize", "stateField": "powerState",
        "offStates": ("deallocat", "stopped"),
        "cpuMetric": CPU_METRIC, "metrics": [CPU_METRIC, NET_IN_METRIC, NET_OUT_METRIC],
        "aggregations": ["Maximum", "Total"], "activityFn": _vm_activity, "activityUnit": "MB/hr",
        "cost": get_sub_cost_map,
        "actionStop": "deallocate_vm", "actionSchedule": "schedule_vm",
        "actionReview": "review_vm_schedule", "stopVerb": "Deallocate", "stopState": "deallocated",
        "stopNote": " (Disks/IPs still bill while deallocated — delete separately if unused.)",
    },
    "mi": {
        "label": "SqlManagedInstance", "noun": "SQL MI", "productCategory": "Managed DB Usage",
        "discover": discover_mis, "sizeField": "miSize", "stateField": "state",
        "offStates": ("stopped",),
        "cpuMetric": MI_CPU_METRIC, "metrics": [MI_CPU_METRIC, MI_IO_METRIC],
        "aggregations": ["Maximum"], "activityFn": _mi_activity, "activityUnit": "ioReq/hr",
        "cost": get_mi_cost_map,
        "actionStop": "stop_managed_instance", "actionSchedule": "schedule_managed_instance",
        "actionReview": "review_mi_schedule", "stopVerb": "Stop", "stopState": "stopped",
        "stopNote": " (Storage/backup keep billing, and reserved/AHB compute isn't refunded — savings shown are the stop-saveable compute+license meters only.)",
    },
}
KIND_ORDER = ["vm", "mi"]


# ── Analysis ───────────────────────────────────────────────────────────────────

def _analyze_kind(kname: str, kind: dict, args: argparse.Namespace, guard: float,
                  days: int, lookback: int, start_iso: str, end_iso: str,
                  cost_start: str, cost_end: str, cost_window: str,
                  sub_name_by_id: dict, active_ids: set, strict: bool) -> dict:
    """Run discover -> scan -> classify -> cost -> build for ONE resource kind."""
    noun = kind["noun"]
    excluded: list[dict] = []
    failed: list[dict] = []

    LOG.log(f"--- {noun}: discovery ---")
    items = kind["discover"]()
    for r in items:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])

    if args.sub:
        key = args.sub.lower()
        items = [v for v in items if key in v["sub_name"].lower() or key == v["subscriptionId"].lower()]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for v in items:
            counts[v["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            items = [v for v in items if v["subscriptionId"] == richest]
            LOG.log(f"  [{noun}] TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        items = [v for v in items if v["subscriptionId"] in active_ids]

    # Skip resources already powered off (nothing to schedule, no live metrics).
    running = []
    for v in items:
        st = (v.get(kind["stateField"]) or "").lower()
        if any(o in st for o in kind["offStates"]):
            excluded.append({"id": v["id"], "name": v["name"], "sub_name": v["sub_name"],
                             "reason": "ALREADY_OFF", "detail": st})
        else:
            running.append(v)
    items = running
    LOG.log(f"  [{noun}] {len(items)} running")

    candidates: list[dict] = []
    if items:
        done = [0]
        dlock = threading.Lock()

        def scan(it: dict) -> dict:
            tz = region_timezone(it["location"])
            merged = _fetch_hourly(it["id"], it["subscriptionId"], start_iso, end_iso,
                                   kind["metrics"], kind["aggregations"])
            if merged is None:
                stats = {"coverage": 0, "days": 0}
                cls = {"status": "METRICS_ERROR", "reason": "metric fetch failed"}
            else:
                stats = bucket_signals(merged, tz, kind["cpuMetric"], kind["activityFn"])
                cls = classify(stats, guard, args.min_history_days)
            with dlock:
                done[0] += 1
                if done[0] % 25 == 0 or done[0] == len(items):
                    LOG.log(f"  [{noun}] scanned {done[0]}/{len(items)}")
            return {**it, "stats": stats, "cls": cls}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned = [f.result() for f in as_completed([ex.submit(scan, v) for v in items])]

        for v in scanned:
            s = v["cls"]["status"]
            if s in ("NO_DATA", "METRICS_ERROR", "INSUFFICIENT_HISTORY"):
                excluded.append({"id": v["id"], "name": v["name"], "sub_name": v["sub_name"],
                                 "reason": s, "detail": v["cls"].get("reason", "")})
                continue
            if s == "ACTIVE":
                continue
            candidates.append(v)
    LOG.log(f"  [{noun}] {len(candidates)} schedulable candidate(s)")

    for v in candidates:
        vetoes, notes = tag_vetoes(v)
        v["vetoes"], v["tag_notes"] = vetoes, notes

    # Cost, scoped to the candidate IDs only (VM: full compute; MI: compute-only).
    ids_by_sub: dict[str, list[str]] = defaultdict(list)
    for v in candidates:
        ids_by_sub[v["subscriptionId"]].append(v["id"])
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if ids_by_sub:
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = kind["cost"](sid, cost_start, cost_end, ids_by_sub[sid])
            with lock:
                cost_maps[sid] = cmap
            LOG.log(f"  [{noun}][{sub_name_by_id.get(sid, sid)[:26]}] "
                    f"{len(cmap)}/{len(ids_by_sub[sid])} priced")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs = {ex.submit(fetch_cost, s): s for s in sorted(ids_by_sub)}
            for fut in as_completed(futs):
                sid = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {sid[:8]}: {exc}")
                    failed.append({"subscriptionId": sid, "phase": f"cost/{kname}", "error": str(exc)[:200]})
                    if strict:
                        raise

    for v in candidates:
        v["cost"], v["currency"] = lookup_cost(cost_maps.get(v["subscriptionId"], {}), v["id"])

    recs = [to_recommendation(v, kind, days, lookback, cost_window) for v in candidates]
    by_sched: dict[str, int] = defaultdict(int)
    for v in candidates:
        by_sched[v["cls"]["schedule"]] += 1
    return {"recs": recs, "excluded": excluded, "failed": failed,
            "scanned": len(items), "candidates": len(candidates), "by_sched": dict(by_sched)}


def analyze(args: argparse.Namespace, lookback: int, guards: dict,
            kinds: list[str], strict: bool) -> tuple[list[dict], dict]:
    days = args.days
    now = datetime.now(timezone.utc)
    start_iso, end_iso, _, _, m_window = last_n_days(now, lookback)
    _, _, cost_start, cost_end, cost_window = last_n_days(now, days)
    LOG.log(f"Metric window: {m_window} | kinds: {', '.join(kinds)} | cost window: {days}d")

    subs = get_subscriptions(args.include_disabled_subs)
    sub_name_by_id = {s["id"]: s["name"] for s in subs}
    active_ids = set(sub_name_by_id)

    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        id_lower = {i.lower(): i for i in active_ids}
        scoped = {id_lower[w] for w in wanted if w in id_lower}
        missing = [w for w in wanted if w not in id_lower]
        active_ids = scoped
        LOG.log(f"MAV scoping (--subs-file): {len(active_ids)}/{len(wanted)} "
                f"subscription(s) in scope.")
        if missing:
            LOG.log(f"  NOTE: {len(missing)} listed sub(s) not visible/active, skipped: "
                    + ", ".join(m[:8] for m in missing))

    all_recs: list[dict] = []
    all_excluded: list[dict] = []
    all_failed: list[dict] = []
    scanned_by_kind: dict[str, int] = {}
    cand_by_kind: dict[str, int] = {}
    by_sched: dict[str, int] = defaultdict(int)

    for kname in kinds:
        kind = KINDS[kname]
        LOG.log(f"=== KIND: {kind['noun']} (guard {guards[kname]:.0f} {kind['activityUnit']}) ===")
        res = _analyze_kind(kname, kind, args, guards[kname], days, lookback,
                            start_iso, end_iso, cost_start, cost_end, cost_window,
                            sub_name_by_id, active_ids, strict)
        all_recs += res["recs"]
        all_excluded += res["excluded"]
        all_failed += res["failed"]
        scanned_by_kind[kname] = res["scanned"]
        cand_by_kind[kname] = res["candidates"]
        for k, v in res["by_sched"].items():
            by_sched[k] += v

    all_recs.sort(key=lambda r: (CONFIDENCE_ORDER.get(r["metadata"]["confidence"], 9),
                                 -(r["potentialSavings"] or 0.0)))

    by_currency: dict[str, float] = defaultdict(float)
    for r in all_recs:
        s = r["potentialSavings"] or 0.0
        if s and r["currency"] not in ("N/A", ""):
            by_currency[r["currency"]] += s
    savings_by_currency = {c: round(v, 2) for c, v in by_currency.items()}
    if savings_by_currency:
        currency = max(savings_by_currency, key=savings_by_currency.get)
    else:
        currency = next((r["currency"] for r in all_recs if r["currency"] not in ("N/A", "")), "USD")
    total_save = savings_by_currency.get(currency, 0.0)
    multi_currency = len(savings_by_currency) > 1

    excl_counts: dict[str, int] = defaultdict(int)
    for e in all_excluded:
        excl_counts[e["reason"]] += 1

    metadata = {
        "script":                 SCRIPT_NAME,
        "window":                 m_window,
        "windowDays":             days,
        "lookbackDays":           lookback,
        "kinds":                  kinds,
        "guards":                 guards,
        "cpuThresholds":          {"shutdownPct": SHUTDOWN_PCT, "schedulePct": SCHEDULE_PCT},
        "businessHours":          f"{BUSINESS_START_HOUR:02d}:00-{BUSINESS_END_HOUR:02d}:00 local, Mon-Fri",
        "savingsRates":           SCHEDULE_SAVINGS_RATE,
        "scannedByKind":          scanned_by_kind,
        "candidatesByKind":       cand_by_kind,
        "recommendations":        len(all_recs),
        "estimatedMonthlySaving": round(total_save, 2),
        "currency":               currency,
        "multiCurrency":          multi_currency,
        "savingsByCurrency":      savings_by_currency,
        "bySchedule":             dict(by_sched),
        "excludedByGuardrail":    dict(excl_counts),
        "strict":                 strict,
        "failedSubscriptions":    all_failed,
    }
    LOG.log(f"Scheduler: {len(all_recs)} recommendation(s), ~{total_save:.2f} {currency}/mo"
            + (f" [+{len(savings_by_currency) - 1} more currency total(s)]" if multi_currency else ""))
    return all_recs, metadata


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
        description="Emit Azure VM + SQL Managed Instance power-scheduling recommendations as JSON (no resizing).")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription per kind (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--kinds", default="vm,mi",
                   help="Comma-separated resource kinds to scan: vm, mi (default: vm,mi).")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--lookback-days", type=int, default=30,
                   help="Hourly CPU/activity window in days (default 30; capped at retention 90).")
    p.add_argument("--min-history-days", type=int, default=MIN_HISTORY_DAYS,
                   help=f"Skip resources with fewer than this many distinct days of history "
                        f"(default {MIN_HISTORY_DAYS}; guards against brand-new resources).")
    p.add_argument("--net-guard-mb", type=float, default=DEFAULT_NET_GUARD_MB,
                   help=f"VM: peak hourly (Net In+Out) MB above which a window is 'busy' and NOT "
                        f"parked, even if CPU is idle (default {DEFAULT_NET_GUARD_MB:.0f}).")
    p.add_argument("--mi-io-guard", type=float, default=DEFAULT_MI_IO_GUARD,
                   help=f"SQL MI: peak io_requests/sec above which a window is 'busy' and NOT "
                        f"parked, even if CPU is idle (default {DEFAULT_MI_IO_GUARD:.0f}).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Scope the run to the subscription IDs listed in a file (one ID per "
                        "line; #-comments and blank lines ignored). Used for MAV-scoped runs.")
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


def main() -> None:
    global _AZURE_CONFIG_DIR
    args = parse_args()

    lookback = max(args.min_history_days, min(args.lookback_days, METRIC_RETENTION_DAYS))
    if lookback != args.lookback_days:
        LOG.log(f"NOTE: lookback clamped to {lookback}d (retention / min history).")

    kinds = [k.strip() for k in args.kinds.split(",") if k.strip()]
    unknown = [k for k in kinds if k not in KINDS]
    if unknown:
        print(f"ERROR: unknown --kinds value(s): {', '.join(unknown)}. Available: {', '.join(KIND_ORDER)}.",
              file=sys.stderr)
        sys.exit(2)
    kinds = [k for k in KIND_ORDER if k in kinds]        # canonical order
    guards = {"vm": args.net_guard_mb, "mi": args.mi_io_guard}

    if ZoneInfo is None:
        LOG.log("WARNING: zoneinfo unavailable (Python < 3.9) — all windows bucketed in UTC.")

    if args.config_dir:
        cfg = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(cfg):
            print(f"ERROR: --config-dir '{args.config_dir}' does not exist.", file=sys.stderr)
            sys.exit(1)
        _AZURE_CONFIG_DIR = cfg
        LOG.log(f"Using client config dir: {cfg}")
    else:
        LOG.log("Using default Azure CLI session (no --config-dir).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")
    ensure_graph_extension()

    recommendations, metadata = analyze(args, lookback, guards, kinds, args.strict)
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
        out = f"scheduler_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
