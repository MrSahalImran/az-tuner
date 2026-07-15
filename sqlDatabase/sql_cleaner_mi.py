#!/usr/bin/env python3
"""
sql_cleaner_mi.py

Sibling of sql_cleaner_json.py for Azure SQL **Managed Instances**. Finds idle
managed instances across a tenant and emits recommendations in the SAME shared
FinOps JSON shape — one recommendation per instance.

Azure bills the INSTANCE (provisioned vCores), not its member databases — so the
managed instance is the unit of waste (exactly like an elastic pool). This engine
therefore scores each instance at the instance level.

Follows the SAME output contract as sql_cleaner_json.py / lb_cleaner_json.py:
  * produces JSON only (no Excel),
  * rolling LAST-30-DAYS window from the run date (via --days),
  * supports --category-json-output for a combining wrapper,
  * region emitted as the ARM code; `action` is a top-level field,
  * standardized subscription selection (--include-disabled-subs / --subs-file).

CATEGORY
--------
  factorKey = "cleaner_asmid_database"

PER-INSTANCE CLASSIFICATION (avg/max ladder — validated live on 8 real MI):
  DEAD   idle AND (0 user databases OR all databases Stopped/Offline)          HIGH
  IDLE   idle but holds Online database(s) with live data → review for removal MEDIUM
  (ACTIVE instances are not emitted.)

  "idle" ⟺ cpu_avg ≤ 5%  AND  cpu_max ≤ 15%  AND  |storage growth| ≤ 1% of reserved.
  CPU avg is the central-tendency signal; the cpu_max ceiling rejects instances
  with real (even intermittent) workloads while tolerating maintenance/backup
  spikes. IO (bytes written, request count) is reported for corroboration but is
  NOT a gate — log/backup churn on an idle instance would false-flag it as active.

GUARDRAILS (excluded, never recommended): INSTANCE_POOL_MEMBER, DR_DATABASE
(a member DB in Restoring/Standby = log-shipping/failover target), DR_TOPOLOGY
(failover-group or distributed-AG participant), DR_CHECK_FAILED (fail-safe on a
failed DR probe), NO_DATA, METRICS_ERROR, INSUFFICIENT_DATA (<30d / <80% coverage
— this also subsumes the too-new guardrail: a fresh instance can't have 30 days of
metrics). Surfaced as counts in category metadata.

Metric set (avg_cpu_percent, io_bytes_written, io_requests, storage_space_used_mb)
is universally valid on every MI — MI is always vCore, so there is no per-model
metric branching or 400-on-invalid fallback (unlike single databases).

USAGE
-----
  python3 sql_cleaner_mi.py --config-dir ~/.itron            # envelope JSON
  python3 sql_cleaner_mi.py --test
  python3 sql_cleaner_mi.py --category-json-output mi.json    # category only (wrapper)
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
FACTOR_KEY = "cleaner_asmid_database"
SCRIPT_NAME = "sql_cleaner_mi.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_METRIC_WORKERS = 10   # parallel Azure Monitor metric fetches
MAX_GUARD_WORKERS  = 8    # parallel DR-topology (failover-group / distributed-AG) checks
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM   = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM      = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MONITOR_RPM     = 240     # be gentle on the Monitor data plane
MAX_RETRIES     = 6
RETRY_BASE_SEC  = 15.0

# ── Idle thresholds ──────────────────────────────────────────────────────────
MI_CPU_AVG_MAX            = 5.0    # % — mean daily CPU must be at/under this
MI_CPU_MAX_CEIL           = 15.0   # % — peak CPU ceiling (tunable; bump to 20 if too strict)
MI_COVERAGE_MIN           = 0.80   # fraction of the window that must have metrics
MI_MIN_DAYS               = 30     # minimum window length to judge an MI for removal
MI_STORAGE_GROWTH_TOL_PCT = 1.0    # storage may grow at most this % of reserved and still be "flat"

# Instance metrics — all valid on EVERY managed instance (MI is always vCore).
MI_METRICS = ["avg_cpu_percent", "io_bytes_written", "io_requests", "storage_space_used_mb"]

# Member-database states that mean the instance is a DR / migration target (exclude).
DR_DB_STATES         = {"restoring", "standby"}
# Member-database states that mean "not serving" (strengthen a delete recommendation).
NONSERVING_DB_STATES = {"stopped", "offline"}
# ─────────────────────────────────────────────────────────────────────────────

# Subscription states that still run/bill resources ("Disabled" stops new billing).
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}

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
                self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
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
        print("         AZURE_CONFIG_DIR=~/.itron az login   ->   --config-dir ~/.itron", file=sys.stderr)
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


# ── Discovery (Resource Graph: paged, tenant-wide) ────────────────────────────

MI_QUERY = """
resources
| where type =~ 'microsoft.sql/managedinstances'
| project id, name,
          subscriptionId, resourceGroup, location,
          skuName = tostring(sku.name), tier = tostring(sku.tier),
          vCores = toint(properties.vCores),
          reservedStorageGB = toint(properties.storageSizeInGB),
          state = tostring(properties.provisioningState),
          instancePoolId = tostring(properties.instancePoolId)
"""

# Member databases grouped to their instance, with lifecycle status.
MI_DB_QUERY = """
resources
| where type =~ 'microsoft.sql/managedinstances/databases'
| extend miId = tolower(substring(id, 0, indexof(id, '/databases/')))
| project miId, dbName = name, status = tostring(properties.status)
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


def discover_managed_instances() -> list[dict]:
    return graph_all(MI_QUERY)


def mi_databases() -> dict[str, list[tuple[str, str]]]:
    """{managed_instance_id_lower: [(db_name, status), …]}. Instances absent here
    have no user databases (only system DBs, which Graph does not list)."""
    out: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for r in graph_all(MI_DB_QUERY):
        out[r["miId"]].append((r["dbName"], r.get("status") or ""))
    return out


# ── Metrics + classification ──────────────────────────────────────────────────

def _mi_metrics_raw(resource_id: str, start_iso: str, end_iso: str) -> dict | None:
    """One P1D metrics call for an instance. Returns {metric_name: metric_obj}.
    MI is always vCore, so the full metric set is valid on every instance — no
    per-model fallback needed. Average+Maximum+Total requested so callers can read
    the aggregation that fits each metric (avg/peak CPU, daily IO totals, storage gauge)."""
    res = az(
        ["monitor", "metrics", "list",
         "--resource", resource_id,
         "--metrics", *MI_METRICS,
         "--start-time", start_iso, "--end-time", end_iso,
         "--interval", "P1D",
         "--aggregation", "Average", "Maximum", "Total"],
        is_monitor=True, quiet=True,
    )
    if not res or "value" not in res:
        return None
    return {m.get("name", {}).get("value"): m for m in res.get("value", [])}


def _series(metric_obj: dict, field: str) -> list[float]:
    """Non-null per-day values for one aggregation of a metric's first timeseries."""
    ts = metric_obj.get("timeseries") or []
    if not ts:
        return []
    data = ts[0].get("data") or []
    return [d.get(field) for d in data if d.get(field) is not None]


def fetch_mi_signals(mi: dict, start_iso: str, end_iso: str) -> dict | None:
    by_name = _mi_metrics_raw(mi["id"], start_iso, end_iso)
    if by_name is None:
        return None

    cpu_avg_days = _series(by_name.get("avg_cpu_percent", {}), "average")
    cpu_max_days = _series(by_name.get("avg_cpu_percent", {}), "maximum")
    wr_days      = _series(by_name.get("io_bytes_written", {}), "total")
    req_days     = _series(by_name.get("io_requests", {}), "total")
    stg_days     = _series(by_name.get("storage_space_used_mb", {}), "average")

    return {
        "coverage_days":    len(cpu_avg_days),
        "cpu_avg":          (sum(cpu_avg_days) / len(cpu_avg_days)) if cpu_avg_days else 0.0,
        "cpu_max":          max(cpu_max_days) if cpu_max_days else 0.0,
        "writes_mb_day":    (sum(wr_days) / len(wr_days) / 1e6) if wr_days else 0.0,
        "io_req_day":       (sum(req_days) / len(req_days)) if req_days else 0.0,
        "storage_used_gb":  (stg_days[-1] / 1024.0) if stg_days else 0.0,
        "storage_delta_gb": ((stg_days[-1] - stg_days[0]) / 1024.0) if len(stg_days) >= 2 else 0.0,
    }


def classify_mi(sig: dict | None, dbs: list[tuple[str, str]],
                reserved_gb: int | None, days: int) -> tuple[str, str]:
    # A member DB receiving logs (Restoring/Standby) means the instance is a DR /
    # migration target — exclude regardless of how idle the compute looks.
    if any((s or "").lower() in DR_DB_STATES for _, s in dbs):
        return "DR_DATABASE", "member database in Restoring/Standby state — DR/migration target"
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    cov = sig["coverage_days"]
    if cov == 0:
        return "NO_DATA", "no metrics emitted in window"
    if days < MI_MIN_DAYS or (cov / days) < MI_COVERAGE_MIN:
        return "INSUFFICIENT_DATA", (f"{cov}/{days} days of metrics "
                                     f"(<{int(MI_COVERAGE_MIN * 100)}% coverage)")

    a_avg, a_max = sig["cpu_avg"], sig["cpu_max"]
    grow = abs(sig["storage_delta_gb"])
    tol  = MI_STORAGE_GROWTH_TOL_PCT / 100.0 * (reserved_gb or 0)
    if not (a_avg <= MI_CPU_AVG_MAX and a_max <= MI_CPU_MAX_CEIL and grow <= tol):
        if a_max > MI_CPU_MAX_CEIL:
            return "ACTIVE", f"cpu peaked {a_max:.0f}% (>{MI_CPU_MAX_CEIL:.0f}%)"
        if a_avg > MI_CPU_AVG_MAX:
            return "ACTIVE", f"cpu avg {a_avg:.1f}% (>{MI_CPU_AVG_MAX:.0f}%)"
        return "ACTIVE", f"storage grew {sig['storage_delta_gb']:+.1f} GB in window"

    # Idle at the compute level — grade confidence by what data the instance holds.
    online     = [n for n, s in dbs if (s or "").lower() == "online"]
    nonserving = [n for n, s in dbs if (s or "").lower() in NONSERVING_DB_STATES]
    idle_txt   = f"cpu avg {a_avg:.2f}%, max {a_max:.0f}%, storage flat"
    if len(dbs) == 0:
        return "DEAD", f"idle ({idle_txt}); 0 user databases"
    if online:
        return "IDLE", f"idle ({idle_txt}); {len(online)} Online database(s) hold live data"
    if nonserving and len(nonserving) == len(dbs):
        return "DEAD", f"idle ({idle_txt}); all {len(dbs)} database(s) Stopped/Offline"
    # Databases present but none Online and not clearly stopped → review to be safe.
    return "IDLE", f"idle ({idle_txt}); {len(dbs)} database(s) present (none Online) — review"


# ── DR-topology guardrail (failover groups + distributed availability groups) ──

def mi_dr_role(mi: dict) -> bool | None:
    """Does this instance participate in a DR topology?
    True  = failover-group or distributed-AG participant (KEEP — high blast radius),
    False = standalone,
    None  = could-not-determine (fail-safe KEEP).
    Failover groups are not indexed in Resource Graph and the CLI has no `list`, so
    the ARM REST endpoints are the authoritative source (validated on a live tenant)."""
    sub  = mi["subscriptionId"]
    rg   = mi["resourceGroup"]
    loc  = _arm_region(mi["location"])
    name = mi["name"]
    mid  = mi["id"].lower()

    # 1) Instance failover groups (location-scoped: RG + region).
    fg_url = (f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}"
              f"/providers/Microsoft.Sql/locations/{loc}"
              f"/instanceFailoverGroups?api-version=2023-08-01")
    fgs = az(["rest", "--method", "GET", "--url", fg_url], subscription_id=sub, quiet=True)
    if fgs is None:
        return None
    for fg in fgs.get("value", []):
        pairs = fg.get("properties", {}).get("managedInstancePairs", []) or []
        for pr in pairs:
            ids = {(pr.get("primaryManagedInstanceId") or "").lower(),
                   (pr.get("partnerManagedInstanceId") or "").lower()}
            if mid in ids:
                return True

    # 2) Distributed availability groups (Managed Instance link) on this instance.
    dag_url = (f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}"
               f"/providers/Microsoft.Sql/managedInstances/{name}"
               f"/distributedAvailabilityGroups?api-version=2023-08-01")
    dags = az(["rest", "--method", "GET", "--url", dag_url], subscription_id=sub, quiet=True)
    if dags is None:
        return None
    if dags.get("value"):
        return True
    return False


# ── Cost Management (one grouped call per subscription) ───────────────────────

def get_mi_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {instance_id_lower: (cost, currency)} for every MI.
    MI meters carry ResourceType 'microsoft.sql/managedinstances' (distinct from
    single databases, which are typed as the server) and ResourceIds drill to
    /managedinstances/<name>; we sum all meters per instance ourselves."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In",
                "values": ["Microsoft.Sql/managedInstances", "microsoft.sql/managedinstances"],
            }},
        },
    }
    result = az(
        ["rest", "--method", "POST",
         "--headers", "Content-Type=application/json",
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
        if rid in out:
            out[rid] = (round(out[rid][0] + cost, 4), cur)
        else:
            out[rid] = (cost, cur)
    return out


# ── Helpers ───────────────────────────────────────────────────────────────────

def _arm_region(region: str) -> str:
    """Azure display name -> ARM region code: 'North Europe' -> 'northeurope'
    (already-coded values like 'westus' pass through unchanged)."""
    return "".join((region or "").split()).lower()


def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


# ── Window ────────────────────────────────────────────────────────────────────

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

CONFIDENCE_ORDER = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}


def mi_to_recommendation(c: dict, days: int, window: str) -> dict:
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    cat = c["category"]                       # DEAD | IDLE
    confidence = "HIGH" if cat == "DEAD" else "MEDIUM"

    vcores = c.get("vCores")
    used   = c.get("storage_used_gb", 0.0)
    resv   = c.get("reservedStorageGB")
    ndb    = c.get("db_count", 0)
    nonline = c.get("online_count", 0)

    idle_clause = (f"idle at the compute level (CPU avg {c['cpu_avg']:.2f}%, peak {c['cpu_max']:.0f}%, "
                   f"storage flat at {used:.1f} GB of {resv} GB) over the last {days} days")

    if cat == "DEAD":
        action, target, del_ids = "delete_sql_managed_instance", "removed", [c["id"]]
        holds = "holds 0 user databases" if ndb == 0 else f"holds {ndb} database(s), all Stopped/Offline"
        base = (f"SQL Managed Instance '{c['name']}' ({c['skuName']}, {vcores} vCores) is {idle_clause} "
                f"and {holds} — a strong removal candidate. Back up any needed state → verify → delete "
                f"the instance.")
    else:
        action, target, del_ids = "review_sql_managed_instance", "review", []
        base = (f"SQL Managed Instance '{c['name']}' ({c['skuName']}, {vcores} vCores) is {idle_clause} "
                f"but holds {nonline} Online database(s) with live data — review for removal. Migrate/export "
                f"the databases → verify → delete the instance, or consolidate onto a shared instance.")
    if monthly > 0:
        base += f" Recovers ~{monthly:.2f} {cur}/month."

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           action,
        "currentConfig": {
            "resourceType":      "SqlManagedInstance",
            "sku":               c["skuName"],
            "tier":              c["tier"],
            "vCores":            vcores,
            "reservedStorageGB": resv,
            "storageUsedGB":     round(used, 1),
            "cpuAvgPercent":     round(c["cpu_avg"], 2),
            "cpuMaxPercent":     round(c["cpu_max"], 1),
            "userDatabases":     ndb,
            "onlineDatabases":   nonline,
        },
        "recommendedConfig": {
            "targetState":        target,
            "deleteResourceIds":  del_ids,
            "backupBeforeDelete": True,
            "requiresReview":     True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":               SCRIPT_NAME,
            "category":             cat,
            "confidence":           confidence,
            "resourceType":         "SqlManagedInstance",
            "resourceGroup":        c["resourceGroup"],
            "vCores":               vcores,
            "reservedStorageGB":    resv,
            "storageUsedGB":        round(used, 1),
            "storageGrowthGB":      round(c.get("storage_delta_gb", 0.0), 2),
            "cpuAvgPercent":        round(c["cpu_avg"], 2),
            "cpuMaxPercent":        round(c["cpu_max"], 1),
            "writesMbPerDay":       round(c.get("writes_mb_day", 0.0), 1),
            "ioRequestsPerDay":     int(c.get("io_req_day", 0)),
            "userDatabases":        ndb,
            "onlineDatabases":      nonline,
            "databaseStates":       c.get("db_states_summary", {}),
            "classificationReason": c.get("reason", ""),
            "costWindowDays":       days,
            "costWindowSavings":    round(cost, 2),
            "annualizedSavings":    round(cost * 365.0 / days, 2),
            "costWindow":           window,
        },
    }


# ── Analysis ───────────────────────────────────────────────────────────────────

def analyze(args: argparse.Namespace, strict: bool) -> tuple[list[dict], dict]:
    days = args.days
    now = datetime.now(timezone.utc)
    start_iso, end_iso, start_date, end_date, window = last_n_days(now, days)
    LOG.log(f"Window: {window}")

    failed: list[dict] = []
    excluded: list[dict] = []

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    sub_name_by_id = {s["id"]: s["name"] for s in subs}
    active_ids = set(sub_name_by_id)

    # ── Phase 1: discovery (Resource Graph) ──────────────────────────────────
    LOG.log("=== Phase 1: Discovery (Resource Graph) ===")
    mis = discover_managed_instances()
    mi_dbs = mi_databases()
    for m in mis:
        m["sub_name"] = sub_name_by_id.get(m["subscriptionId"], m["subscriptionId"][:8])

    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        for missing in sorted(wanted - {i.lower() for i in active_ids}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        mis = [m for m in mis if m["subscriptionId"].lower() in wanted]
    elif args.sub:
        key = args.sub.lower()
        mis = [m for m in mis if key in m["sub_name"].lower() or key == m["subscriptionId"].lower()]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for m in mis:
            counts[m["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            mis = [m for m in mis if m["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        # Default: restrict to the active subscription set (or all if --include-disabled-subs).
        mis = [m for m in mis if m["subscriptionId"] in active_ids]

    LOG.log(f"Phase 1 done — {len(mis)} managed instance(s)")

    # ── Phase 2m: instance metrics + classification ──────────────────────────
    idle_candidates: list[dict] = []
    if mis:
        LOG.log(f"=== Phase 2m: Instance metrics ({MAX_METRIC_WORKERS} parallel) ===")
        done = [0]; dlock = threading.Lock()

        def scan(mi: dict) -> dict:
            dbs = mi_dbs.get(mi["id"].lower(), [])
            if mi.get("instancePoolId"):
                # Bills via the instance pool, not standalone — different unit of waste.
                status, reason, sig = "INSTANCE_POOL_MEMBER", "member of an instance pool", None
            else:
                sig = fetch_mi_signals(mi, start_iso, end_iso)
                status, reason = classify_mi(sig, dbs, mi.get("reservedStorageGB"), days)
            with dlock:
                done[0] += 1
                if done[0] % 5 == 0 or done[0] == len(mis):
                    LOG.log(f"  scanned {done[0]}/{len(mis)}")
            return {**mi, "dbs": dbs, "status": status, "reason": reason, "sig": sig}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned = [f.result() for f in as_completed([ex.submit(scan, m) for m in mis])]

        for m in scanned:
            base = {"id": m["id"], "name": m["name"], "sub_name": m["sub_name"],
                    "subscriptionId": m["subscriptionId"], "resourceGroup": m["resourceGroup"],
                    "location": m["location"], "skuName": m["skuName"], "tier": m["tier"]}
            if m["status"] in ("DEAD", "IDLE"):
                idle_candidates.append(m)
            elif m["status"] == "ACTIVE":
                continue
            else:
                excluded.append({**base, "reason": m["status"], "detail": m["reason"]})
        LOG.log(f"Phase 2m done — {len(idle_candidates)} idle candidate(s)")

    # ── Phase 2m-DR: failover-group / distributed-AG guardrail ───────────────
    if idle_candidates:
        LOG.log(f"=== Phase 2m-DR: DR topology check ({MAX_GUARD_WORKERS} parallel) ===")
        survivors: list[dict] = []
        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = {ex.submit(mi_dr_role, m): m for m in idle_candidates}
            for fut in as_completed(futs):
                m = futs[fut]
                sec = fut.result()
                if sec is False:
                    survivors.append(m)
                    continue
                reason = "DR_TOPOLOGY" if sec is True else "DR_CHECK_FAILED"
                detail = ("failover-group / distributed-AG participant" if sec is True
                          else "could not determine DR role — excluded (fail-safe)")
                excluded.append({"id": m["id"], "name": m["name"], "sub_name": m["sub_name"],
                                 "subscriptionId": m["subscriptionId"], "resourceGroup": m["resourceGroup"],
                                 "location": m["location"], "skuName": m["skuName"], "tier": m["tier"],
                                 "reason": reason, "detail": detail})
        idle_candidates = survivors
        LOG.log(f"Phase 2m-DR done — {len(idle_candidates)} instance(s) after DR exclusion")

    # ── Phase 3: cost ─────────────────────────────────────────────────────────
    subs_with = sorted({m["subscriptionId"] for m in idle_candidates})
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if subs_with:
        LOG.log(f"=== Phase 3: Cost — {len(subs_with)} sub(s) ===")
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_mi_cost_map(sid, start_date, end_date)
            with lock:
                cost_maps[sid] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sid, sid)[:30]}] {len(cmap)} instance(s) priced")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs = {ex.submit(fetch_cost, s): s for s in subs_with}
            for fut in as_completed(futs):
                sid = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost {sid[:8]}: {exc}")
                    failed.append({"subscriptionId": sid, "phase": "cost", "error": str(exc)[:200]})
                    if strict:
                        raise

    # ── Assemble records ─────────────────────────────────────────────────────
    mi_rows: list[dict] = []
    for m in idle_candidates:
        cost, cur = cost_maps.get(m["subscriptionId"], {}).get(m["id"].lower(), (0.0, "N/A"))
        sig = m["sig"] or {}
        dbs = m["dbs"]
        states: dict[str, int] = defaultdict(int)
        for _, s in dbs:
            states[s or "Unknown"] += 1
        online = sum(1 for _, s in dbs if (s or "").lower() == "online")
        mi_rows.append({
            "category": m["status"], "name": m["name"], "sub_name": m["sub_name"],
            "subscriptionId": m["subscriptionId"], "resourceGroup": m["resourceGroup"],
            "location": m["location"], "skuName": m["skuName"], "tier": m["tier"],
            "vCores": m.get("vCores"), "reservedStorageGB": m.get("reservedStorageGB"),
            "cpu_avg": sig.get("cpu_avg", 0.0), "cpu_max": sig.get("cpu_max", 0.0),
            "storage_used_gb": sig.get("storage_used_gb", 0.0),
            "storage_delta_gb": sig.get("storage_delta_gb", 0.0),
            "writes_mb_day": sig.get("writes_mb_day", 0.0), "io_req_day": sig.get("io_req_day", 0.0),
            "db_count": len(dbs), "online_count": online, "db_states_summary": dict(states),
            "reason": m.get("reason", ""), "cost": cost, "currency": cur, "id": m["id"],
        })

    recommendations = [mi_to_recommendation(c, days, window) for c in mi_rows]
    recommendations.sort(key=lambda r: (CONFIDENCE_ORDER.get(r["metadata"]["confidence"], 9),
                                        -(r["potentialSavings"] or 0.0)))

    # Per-currency rollup. NEVER sum potentialSavings across currencies — bucket by
    # currency. savingsByCurrency is authoritative; the flat estimatedMonthlySaving
    # reports the single largest currency only and sets multiCurrency.
    by_currency: dict[str, float] = defaultdict(float)
    for r in recommendations:
        s = r["potentialSavings"] or 0.0
        if s and r["currency"] not in ("N/A", ""):
            by_currency[r["currency"]] += s
    savings_by_currency = {c: round(v, 2) for c, v in by_currency.items()}
    if savings_by_currency:
        currency = max(savings_by_currency, key=savings_by_currency.get)
    else:
        currency = next((r["currency"] for r in recommendations if r["currency"] not in ("N/A", "")), "USD")
    total_save = savings_by_currency.get(currency, 0.0)
    multi_currency = len(savings_by_currency) > 1

    excl_counts: dict[str, int] = defaultdict(int)
    for e in excluded:
        excl_counts[e["reason"]] += 1
    dead_n = sum(1 for r in mi_rows if r["category"] == "DEAD")
    review_n = sum(1 for r in mi_rows if r["category"] == "IDLE")

    metadata = {
        "script":                   SCRIPT_NAME,
        "window":                   window,
        "windowDays":               days,
        "managedInstancesScanned":  len(mis),
        "idleInstances":            len(mi_rows),
        "deadInstances":            dead_n,
        "reviewInstances":          review_n,
        "recommendations":          len(recommendations),
        "estimatedMonthlySaving":   round(total_save, 2),
        "currency":                 currency,
        "multiCurrency":            multi_currency,
        "savingsByCurrency":        savings_by_currency,
        "excludedByGuardrail":      dict(excl_counts),
        "strict":                   strict,
        "failedSubscriptions":      failed,
    }
    LOG.log(f"SQL MI cleaner: {len(recommendations)} recommendation(s) "
            f"(DEAD {dead_n}, IDLE/review {review_n}), ~{total_save:.2f} {currency}/mo"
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
        description="Emit idle Azure SQL Managed Instance cleanup recommendations as JSON.")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--days", type=int, default=30, help="Lookback window in days (default 30; MI needs >=30).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.itron).")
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

    recommendations, metadata = analyze(args, args.strict)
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
        out = f"idle_sqlmi_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
