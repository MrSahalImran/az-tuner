#!/usr/bin/env python3
"""
sql_cleaner_json.py

JSON variant of sql_cleaner.py. Finds IDLE standalone Azure SQL databases and
EMPTY/IDLE elastic pools across a tenant, and emits a single recommendation
CATEGORY in the shared FinOps JSON shape — one recommendation per resource.

This is the SQL sibling of lb_cleaner_json.py and follows the SAME output contract:
  * produces JSON only (no Excel),
  * rolling LAST-30-DAYS window from the run date (via --days),
  * supports --category-json-output for a combining wrapper,
  * region emitted as the ARM code; `action` is a top-level field,
  * standardized subscription selection (--include-disabled-subs).

CATEGORY
--------
  factorKey = "cleaner_asd_database"

PER-RESOURCE CLASSIFICATION
---------------------------
  Standalone databases (Microsoft.Sql/servers/databases, non-pool, Online):
    DEAD  0 sessions/conns and ~0% activity/writes over the window        HIGH
    IDLE  activity<5% and writes<1% and sessions<5                        MEDIUM
  Elastic pools (Microsoft.Sql/servers/elasticPools — Azure bills the pool):
    EMPTY 0 member databases → capacity 100% wasted                       HIGH
    IDLE  members present but ~no work over the window                    MEDIUM
  (ACTIVE resources are not emitted.)

GUARDRAILS (excluded, never recommended): TOO_NEW, INSUFFICIENT_DATA, DR_MEMBER,
DR_CHECK_FAILED, NO_DATA, METRICS_ERROR — surfaced as counts in category metadata.
The DR_MEMBER / DR_CHECK_FAILED guardrail applies to BOTH standalone databases AND
elastic pools: any database (or pool member) that participates in a geo-replication /
failover-group topology in EITHER role — primary or secondary — is DR infrastructure
and is never recommended for deletion (an idle-looking FG/geo PRIMARY is protected too,
not just the secondary). INSUFFICIENT_DATA excludes resources whose window carries too
few days of metrics to judge confidently.

USAGE
-----
  python3 sql_cleaner_json.py --config-dir ~/.eptura            # envelope JSON
  python3 sql_cleaner_json.py --test
  python3 sql_cleaner_json.py --category-json-output sql.json    # category only (wrapper)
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
FACTOR_KEY = "cleaner_asd_database"
SCRIPT_NAME = "sql_cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_METRIC_WORKERS = 10   # parallel Azure Monitor metric fetches
MAX_GUARD_WORKERS  = 8    # parallel replica-link (geo-secondary) checks
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM   = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM      = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MONITOR_RPM     = 240     # be gentle on the Monitor data plane
MAX_RETRIES     = 6
RETRY_BASE_SEC  = 15.0

# ── Idle thresholds (percent of the resource's own limit) ────────────────────
DEAD_PCT          = 1.0
IDLE_ACTIVITY_PCT = 5.0
IDLE_WRITE_PCT    = 1.0
IDLE_SESSIONS_MAX = 5

# Minimum metric coverage (fraction of window days that must carry data) to make a
# confident DEAD/IDLE call. Below this the resource is excluded as INSUFFICIENT_DATA:
# a recently created/restored or mostly-paused DB emits too few days to judge, and it
# may also lack a reliable creationDate (so the TOO_NEW check alone cannot catch it).
MIN_COVERAGE_FRAC = 0.8

BASE_METRICS = ["cpu_percent", "log_write_percent", "sessions_count", "connection_successful"]
POOL_BASE_METRICS = ["cpu_percent", "log_write_percent", "sessions_count"]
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

GRAPH_QUERY = """
resources
| where type =~ 'microsoft.sql/servers/databases'
| where name != 'master'
| where isnull(properties.elasticPoolId)
| where kind !contains 'datawarehouse'
| where tostring(sku.tier) != 'DataWarehouse'
| where properties.status =~ 'Online'
| project id, name,
          server = tostring(split(id,'/')[8]),
          subscriptionId, resourceGroup, location,
          skuName = tostring(sku.name), tier = tostring(sku.tier),
          creationDate = tostring(properties.creationDate)
"""

POOL_QUERY = """
resources
| where type =~ 'microsoft.sql/servers/elasticpools'
| project id, name,
          server = tostring(split(id,'/')[8]),
          subscriptionId, resourceGroup, location,
          skuName = tostring(sku.name), tier = tostring(sku.tier),
          capacity = toint(sku.capacity),
          creationDate = tostring(properties.creationDate)
"""

MEMBER_QUERY = """
resources
| where type =~ 'microsoft.sql/servers/databases'
| where isnotnull(properties.elasticPoolId)
| summarize members = count() by poolId = tolower(tostring(properties.elasticPoolId))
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


def discover_databases() -> list[dict]:
    return graph_all(GRAPH_QUERY)


def discover_pools() -> list[dict]:
    return graph_all(POOL_QUERY)


def pool_member_counts() -> dict[str, int]:
    return {r["poolId"]: r["members"] for r in graph_all(MEMBER_QUERY)}


# ── Metrics + classification ──────────────────────────────────────────────────

def _agg(metric_obj: dict, field: str, how: str) -> tuple[float, int]:
    ts = metric_obj.get("timeseries") or []
    if not ts:
        return 0.0, 0
    data = ts[0].get("data") or []
    vals = [d.get(field) for d in data if d.get(field) is not None]
    if not vals:
        return 0.0, 0
    return (sum(vals) if how == "sum" else max(vals)), len(vals)


def _metrics_raw(resource_id: str, metrics: list[str], fallback: list[str],
                 start_iso: str, end_iso: str) -> dict | None:
    def _call(ms: list[str]) -> Any:
        return az(
            ["monitor", "metrics", "list",
             "--resource", resource_id,
             "--metrics", *ms,
             "--start-time", start_iso, "--end-time", end_iso,
             "--interval", "P1D",
             "--aggregation", "Total", "Maximum"],
            is_monitor=True, quiet=True,
        )

    res = _call(metrics)
    if not res or "value" not in res:
        res = _call(fallback)
    if not res or "value" not in res:
        return None
    return {m.get("name", {}).get("value"): m for m in res.get("value", [])}


def metrics_for(db: dict) -> list[str]:
    if purchase_model(db["tier"]) == "DTU":
        return BASE_METRICS + ["dtu_consumption_percent"]
    if compute_tier(db["skuName"]) == "Serverless":
        return BASE_METRICS + ["app_cpu_percent"]
    return BASE_METRICS


def fetch_signals(db: dict, start_iso: str, end_iso: str) -> dict | None:
    by_name = _metrics_raw(db["id"], metrics_for(db), BASE_METRICS, start_iso, end_iso)
    if by_name is None:
        return None

    def mx(name): return _agg(by_name.get(name, {}), "maximum", "max")
    def tot(name): return _agg(by_name.get(name, {}), "total", "sum")

    cpu_max, n1   = mx("cpu_percent")
    dtu_max, n2   = mx("dtu_consumption_percent")
    app_max, n3   = mx("app_cpu_percent")
    write_max, n4 = mx("log_write_percent")
    sess_max, n5  = mx("sessions_count")
    conn_tot, n6  = tot("connection_successful")

    coverage = max(n1, n2, n3, n4, n5, n6)
    return {
        "activity": max(cpu_max, dtu_max, app_max),
        "writes":   write_max,
        "sessions": sess_max,
        "conns":    conn_tot,
        "coverage": coverage,
    }


def classify(sig: dict | None, min_cov: int = 1) -> tuple[str, str]:
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    if sig["coverage"] == 0:
        return "NO_DATA", "no metrics emitted in window"
    if sig["coverage"] < min_cov:
        return "INSUFFICIENT_DATA", (f"only {int(sig['coverage'])} day(s) of metrics "
                                     f"(< {min_cov} required for a confident call)")
    a, w, s, c = sig["activity"], sig["writes"], sig["sessions"], sig["conns"]
    if s == 0 and c == 0 and a < DEAD_PCT and w < DEAD_PCT:
        return "DEAD", "0 sessions, 0 connections, ~0% activity/writes"
    if a < IDLE_ACTIVITY_PCT and w < IDLE_WRITE_PCT and s < IDLE_SESSIONS_MAX:
        return "IDLE", f"activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"
    return "ACTIVE", f"activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"


def pool_metrics_for(pool: dict) -> list[str]:
    if purchase_model(pool["tier"]) == "DTU":
        return POOL_BASE_METRICS + ["dtu_consumption_percent"]
    return POOL_BASE_METRICS


def fetch_pool_signals(pool: dict, start_iso: str, end_iso: str) -> dict | None:
    by_name = _metrics_raw(pool["id"], pool_metrics_for(pool), POOL_BASE_METRICS, start_iso, end_iso)
    if by_name is None:
        return None

    def mx(name): return _agg(by_name.get(name, {}), "maximum", "max")

    cpu_max, n1   = mx("cpu_percent")
    dtu_max, n2   = mx("dtu_consumption_percent")
    write_max, n3 = mx("log_write_percent")
    sess_max, n4  = mx("sessions_count")
    return {
        "activity": max(cpu_max, dtu_max),
        "writes":   write_max,
        "sessions": sess_max,
        "coverage": max(n1, n2, n3, n4),
    }


def classify_pool(members: int, sig: dict | None, min_cov: int = 1) -> tuple[str, str]:
    if members == 0:
        return "EMPTY", "0 databases — pool capacity is 100% wasted"
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    if sig["coverage"] == 0:
        return "NO_DATA", "no metrics emitted in window"
    if sig["coverage"] < min_cov:
        return "INSUFFICIENT_DATA", (f"only {int(sig['coverage'])} day(s) of metrics "
                                     f"(< {min_cov} required for a confident call)")
    a, w, s = sig["activity"], sig["writes"], sig["sessions"]
    if a < IDLE_ACTIVITY_PCT and w < IDLE_WRITE_PCT:
        return "IDLE", f"{members} member(s), activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"
    return "ACTIVE", f"{members} member(s), activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"


def is_dr_member(db: dict) -> bool | None:
    """Does this database participate in a geo-replication / failover-group topology in
    EITHER role? Returns True if it has ANY replication link (primary OR secondary),
    False if it is a standalone database with no links, None if the check could not be
    performed (fail-safe: the caller excludes on None). Protecting the PRIMARY as well as
    the secondary prevents recommending deletion of a DR/FG member that merely reads idle
    — deleting a geo/FG primary silently breaks the failover pair and its listener."""
    links = az(["sql", "db", "replica", "list-links",
                "--resource-group", db["resourceGroup"],
                "--server", db["server"], "--name", db["name"]],
               subscription_id=db["subscriptionId"], quiet=True)
    if links is None:
        return None
    return bool(links)


def pool_is_geo_secondary(pool: dict) -> bool | None:
    """Is this elastic pool part of a DR / geo-replication topology?
    True = it is a DR member (KEEP), False = not, None = could-not-determine
    (fail-safe exclude). An elastic pool is not itself geo-replicated — its member
    databases are — so, mirroring is_dr_member at pool granularity, we check:
      1) whether the pool's SERVER hosts any failover group in Secondary role
         (covers member pools AND empty pools sitting on a standby server), then
      2) whether any member database participates in geo-replication in EITHER role
         (primary or secondary) — a geo/FG PRIMARY member is DR too, not just a
         secondary."""
    rg, srv, sub = pool["resourceGroup"], pool["server"], pool["subscriptionId"]
    # 1) Failover groups on the server. A Secondary-role group means the whole
    #    server is a DR standby — nothing on it should be recommended for deletion.
    fgs = az(["sql", "failover-group", "list", "--resource-group", rg, "--server", srv],
             subscription_id=sub, quiet=True)
    if fgs is None:
        return None
    for fg in fgs:
        if "secondary" in (fg.get("replicationRole") or "").lower():
            return True
    # 2) Geo-replication (with or without a failover group): inspect member databases.
    #    ANY replica link (primary OR secondary) marks the member — and thus the pool —
    #    as DR infrastructure, so an idle-looking geo/FG PRIMARY pool is protected too.
    dbs = az(["sql", "elastic-pool", "list-dbs",
              "--resource-group", rg, "--server", srv, "--name", pool["name"]],
             subscription_id=sub, quiet=True)
    if dbs is None:
        return None
    for db in dbs:
        links = az(["sql", "db", "replica", "list-links",
                    "--resource-group", rg, "--server", srv, "--name", db["name"]],
                   subscription_id=sub, quiet=True)
        if links is None:
            return None
        if links:
            return True
    return False


# ── Cost Management (one grouped call per subscription) ───────────────────────

def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for every SQL DB/pool.
    SQL meters carry ResourceType 'microsoft.sql/servers' but ResourceIds drill down to
    /databases/<name> and /elasticpools/<name>, so we filter by the server type and match
    the per-resource ResourceId ourselves downstream."""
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
                "values": ["Microsoft.Sql/servers", "microsoft.sql/servers"],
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


# ── SKU helpers ───────────────────────────────────────────────────────────────

def purchase_model(tier: str) -> str:
    return "DTU" if tier in ("Basic", "Standard", "Premium") else "vCore"


def compute_tier(sku_name: str) -> str:
    return "Serverless" if "_S_" in (sku_name or "") else "Provisioned"


def _arm_region(region: str) -> str:
    """Azure display name -> ARM region code: 'UK South' -> 'uksouth'."""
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


def db_to_recommendation(c: dict, days: int, window: str) -> dict:
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    cat = c["category"]                       # DEAD | IDLE
    confidence = "HIGH" if cat == "DEAD" else "MEDIUM"

    if cat == "DEAD":
        base = (f"SQL database '{c['name']}' on server '{c['server']}' ({c['skuName']}, {c['tier']}) "
                f"had 0 sessions, 0 connections and ~0% activity/writes over the last {days} days — "
                f"nothing has touched it.")
    else:
        base = (f"SQL database '{c['name']}' on server '{c['server']}' ({c['skuName']}, {c['tier']}) "
                f"peaked at {c['activity']:.1f}% activity, {c['writes']:.1f}% writes, "
                f"{int(c['sessions'])} sessions over the last {days} days — connected but no real work.")
    base += (f" Back up (BACPAC) → verify → delete to recover ~{monthly:.2f} {cur}/month."
             if monthly > 0 else " Back up (BACPAC) → verify → delete.")

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           "delete_sql_database",
        "currentConfig": {
            "resourceType":     "SqlDatabase",
            "sku":              c["skuName"],
            "tier":             c["tier"],
            "purchaseModel":    c["model"],
            "computeTier":      c["compute"],
            "activityPercent":  round(c["activity"], 1),
            "writePercent":     round(c["writes"], 1),
            "sessionsMax":      int(c["sessions"]),
            "connectionsTotal": int(c["conns"]),
        },
        "recommendedConfig": {
            "targetState":        "removed",
            "deleteResourceIds":  [c["id"]],
            "backupBeforeDelete": True,
            "requiresReview":     True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":              SCRIPT_NAME,
            "category":            cat,
            "confidence":          confidence,
            "resourceType":        "SqlDatabase",
            "server":              c["server"],
            "resourceGroup":       c["resourceGroup"],
            "purchaseModel":       c["model"],
            "computeTier":         c["compute"],
            "classificationReason": c.get("reason", ""),
            "costWindowDays":      days,
            "costWindowSavings":   round(cost, 2),
            "annualizedSavings":   round(cost * 365.0 / days, 2),
            "costWindow":          window,
        },
    }


def pool_to_recommendation(c: dict, days: int, window: str) -> dict:
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    cat = c["category"]                       # EMPTY | IDLE
    confidence = "HIGH" if cat == "EMPTY" else "MEDIUM"

    if cat == "EMPTY":
        action, target, del_ids = "delete_elastic_pool", "removed", [c["id"]]
        base = (f"Elastic pool '{c['name']}' on server '{c['server']}' ({c['skuName']}) has 0 member "
                f"databases — its provisioned capacity is 100% wasted. Delete the pool.")
    else:
        action, target, del_ids = "review_elastic_pool", "review", []
        base = (f"Elastic pool '{c['name']}' on server '{c['server']}' ({c['skuName']}) has {c['members']} "
                f"member(s) but ~no work (activity {c['activity']:.1f}%, writes {c['writes']:.1f}%) over the "
                f"last {days} days. Consolidate members out and delete, or downsize the pool.")
    if monthly > 0:
        base += f" ~{monthly:.2f} {cur}/month recoverable."

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           action,
        "currentConfig": {
            "resourceType":    "ElasticPool",
            "sku":             c["skuName"],
            "tier":            c["tier"],
            "purchaseModel":   c["model"],
            "capacity":        c.get("capacity"),
            "memberDatabases": c["members"],
            "activityPercent": round(c["activity"], 1),
            "writePercent":    round(c["writes"], 1),
            "sessionsMax":     int(c["sessions"]),
        },
        "recommendedConfig": {
            "targetState":       target,
            "deleteResourceIds": del_ids,
            "requiresReview":    True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":              SCRIPT_NAME,
            "category":            cat,
            "confidence":          confidence,
            "resourceType":        "ElasticPool",
            "server":              c["server"],
            "resourceGroup":       c["resourceGroup"],
            "purchaseModel":       c["model"],
            "capacity":            c.get("capacity"),
            "memberDatabases":     c["members"],
            "classificationReason": c.get("reason", ""),
            "costWindowDays":      days,
            "costWindowSavings":   round(cost, 2),
            "annualizedSavings":   round(cost * 365.0 / days, 2),
            "costWindow":          window,
        },
    }


# ── Analysis ───────────────────────────────────────────────────────────────────

def analyze(args: argparse.Namespace, strict: bool) -> tuple[list[dict], dict]:
    days = args.days
    min_cov = max(1, int(round(MIN_COVERAGE_FRAC * days)))
    now = datetime.now(timezone.utc)
    start_iso, end_iso, start_date, end_date, window = last_n_days(now, days)
    start_dt = now - timedelta(days=days)
    LOG.log(f"Window: {window}")

    failed: list[dict] = []
    excluded: list[dict] = []

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    sub_name_by_id = {s["id"]: s["name"] for s in subs}
    active_ids = set(sub_name_by_id)

    # ── Phase 1: discovery (Resource Graph) ──────────────────────────────────
    LOG.log("=== Phase 1: Discovery (Resource Graph) ===")
    dbs = discover_databases()
    pools = discover_pools()
    members = pool_member_counts()
    for r in dbs + pools:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])

    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        for missing in sorted(wanted - {i.lower() for i in active_ids}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        dbs   = [d for d in dbs if d["subscriptionId"].lower() in wanted]
        pools = [p for p in pools if p["subscriptionId"].lower() in wanted]
    elif args.sub:
        key = args.sub.lower()
        def _match(r): return key in r["sub_name"].lower() or key == r["subscriptionId"].lower()
        dbs   = [d for d in dbs if _match(d)]
        pools = [p for p in pools if _match(p)]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for r in dbs + pools:
            counts[r["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            dbs   = [d for d in dbs if d["subscriptionId"] == richest]
            pools = [p for p in pools if p["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        # Default: restrict to the active subscription set (or all if --include-disabled-subs).
        dbs   = [d for d in dbs if d["subscriptionId"] in active_ids]
        pools = [p for p in pools if p["subscriptionId"] in active_ids]

    empty_n = sum(1 for p in pools if members.get(p["id"].lower(), 0) == 0)
    LOG.log(f"Phase 1 done — {len(dbs)} standalone database(s), "
            f"{len(pools)} elastic pool(s) ({empty_n} empty)")

    # ── Phase 2: DB metrics + classification ─────────────────────────────────
    idle_candidates: list[dict] = []
    if dbs:
        LOG.log(f"=== Phase 2: DB metrics ({MAX_METRIC_WORKERS} parallel) ===")
        done = [0]; dlock = threading.Lock()

        def scan(db: dict) -> dict:
            sig = fetch_signals(db, start_iso, end_iso)
            status, reason = classify(sig, min_cov)
            with dlock:
                done[0] += 1
                if done[0] % 25 == 0 or done[0] == len(dbs):
                    LOG.log(f"  scanned {done[0]}/{len(dbs)}")
            return {**db, "status": status, "reason": reason, "sig": sig}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned = [f.result() for f in as_completed([ex.submit(scan, d) for d in dbs])]

        for d in scanned:
            base = {"id": d["id"], "name": d["name"], "server": d["server"],
                    "sub_name": d["sub_name"], "subscriptionId": d["subscriptionId"],
                    "resourceGroup": d["resourceGroup"], "location": d["location"],
                    "skuName": d["skuName"], "tier": d["tier"]}
            if d["status"] in ("NO_DATA", "METRICS_ERROR", "INSUFFICIENT_DATA"):
                excluded.append({**base, "reason": d["status"], "detail": d["reason"]})
                continue
            if d["status"] == "ACTIVE":
                continue
            created = (d.get("creationDate") or "").replace("Z", "+00:00")
            try:
                if created and datetime.fromisoformat(created) > start_dt:
                    excluded.append({**base, "reason": "TOO_NEW",
                                     "detail": f"created {d['creationDate']} (within window)"})
                    continue
            except ValueError:
                pass
            idle_candidates.append({**d, **base})
        LOG.log(f"Phase 2 done — {len(idle_candidates)} idle candidate(s)")

    # ── Phase 2b: geo-secondary guardrail ────────────────────────────────────
    if idle_candidates:
        LOG.log(f"=== Phase 2b: DR-member check ({MAX_GUARD_WORKERS} parallel) ===")
        survivors: list[dict] = []
        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = {ex.submit(is_dr_member, d): d for d in idle_candidates}
            for fut in as_completed(futs):
                d = futs[fut]
                member = fut.result()
                if member is False:
                    survivors.append(d)
                    continue
                reason = "DR_MEMBER" if member is True else "DR_CHECK_FAILED"
                detail = ("geo-replication / failover-group member (primary or secondary) — DR, excluded"
                          if member is True
                          else "could not determine DR role — excluded (fail-safe)")
                excluded.append({"id": d["id"], "name": d["name"], "server": d["server"],
                                 "sub_name": d["sub_name"], "skuName": d["skuName"],
                                 "tier": d["tier"], "reason": reason, "detail": detail})
        idle_candidates = survivors
        LOG.log(f"Phase 2b done — {len(idle_candidates)} idle after DR exclusion")

    # ── Phase 2p: elastic pools ──────────────────────────────────────────────
    wasteful_pools: list[dict] = []
    if pools:
        LOG.log(f"=== Phase 2p: Elastic pools ({MAX_METRIC_WORKERS} parallel) ===")

        def scan_pool(pool: dict) -> dict:
            n = members.get(pool["id"].lower(), 0)
            sig = None if n == 0 else fetch_pool_signals(pool, start_iso, end_iso)
            status, reason = classify_pool(n, sig, min_cov)
            return {**pool, "members": n, "status": status, "reason": reason, "sig": sig}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned_pools = [f.result() for f in as_completed([ex.submit(scan_pool, p) for p in pools])]

        for p in scanned_pools:
            pbase = {"id": p["id"], "name": p["name"], "server": p["server"],
                     "sub_name": p["sub_name"], "subscriptionId": p["subscriptionId"],
                     "resourceGroup": p["resourceGroup"], "location": p["location"],
                     "skuName": p["skuName"], "tier": p["tier"]}
            if p["status"] in ("NO_DATA", "METRICS_ERROR", "INSUFFICIENT_DATA"):
                excluded.append({**pbase, "reason": p["status"], "detail": f"pool: {p['reason']}"})
                continue
            if p["status"] == "ACTIVE":
                continue
            created = (p.get("creationDate") or "").replace("Z", "+00:00")
            try:
                if created and datetime.fromisoformat(created) > start_dt:
                    excluded.append({**pbase, "reason": "TOO_NEW",
                                     "detail": f"pool created {p['creationDate']} (within window)"})
                    continue
            except ValueError:
                pass
            wasteful_pools.append(p)
        LOG.log(f"Phase 2p done — {len(wasteful_pools)} wasteful pool(s)")

    # ── Phase 2p-DR: geo-secondary guardrail for POOLS (mirror of Phase 2b) ───
    # A pool flagged EMPTY/IDLE may be a geo-replication / failover DR secondary —
    # passive by design, so it reads ~0 activity and looks "wasteful". Exclude any
    # such pool exactly like standalone geo-secondary databases (fail-safe on error).
    if wasteful_pools:
        LOG.log(f"=== Phase 2p-DR: Pool DR/geo-secondary check ({MAX_GUARD_WORKERS} parallel) ===")
        survivors: list[dict] = []
        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = {ex.submit(pool_is_geo_secondary, p): p for p in wasteful_pools}
            for fut in as_completed(futs):
                p = futs[fut]
                sec = fut.result()
                if sec is False:
                    survivors.append(p)
                    continue
                reason = "DR_MEMBER" if sec is True else "DR_CHECK_FAILED"
                detail = ("geo-replication / failover-group member pool (primary or secondary) — DR, excluded"
                          if sec is True
                          else "could not determine pool DR role — excluded (fail-safe)")
                excluded.append({"id": p["id"], "name": p["name"], "server": p["server"],
                                 "sub_name": p["sub_name"], "subscriptionId": p["subscriptionId"],
                                 "resourceGroup": p["resourceGroup"], "location": p["location"],
                                 "skuName": p["skuName"], "tier": p["tier"],
                                 "reason": reason, "detail": detail})
        wasteful_pools = survivors
        LOG.log(f"Phase 2p-DR done — {len(wasteful_pools)} pool(s) after DR exclusion")

    # ── Phase 3: cost ─────────────────────────────────────────────────────────
    subs_with = sorted({d["subscriptionId"] for d in idle_candidates}
                       | {p["subscriptionId"] for p in wasteful_pools})
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if subs_with:
        LOG.log(f"=== Phase 3: Cost — {len(subs_with)} sub(s) ===")
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_cost_map(sid, start_date, end_date)
            with lock:
                cost_maps[sid] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sid, sid)[:30]}] {len(cmap)} resource(s) priced")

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
    db_rows: list[dict] = []
    for d in idle_candidates:
        cost, cur = cost_maps.get(d["subscriptionId"], {}).get(d["id"].lower(), (0.0, "N/A"))
        db_rows.append({
            "category": d["status"], "name": d["name"], "server": d["server"],
            "sub_name": d["sub_name"], "subscriptionId": d["subscriptionId"],
            "resourceGroup": d["resourceGroup"], "location": d["location"],
            "skuName": d["skuName"], "tier": d["tier"],
            "model": purchase_model(d["tier"]), "compute": compute_tier(d["skuName"]),
            "activity": d["sig"]["activity"], "writes": d["sig"]["writes"],
            "sessions": d["sig"]["sessions"], "conns": d["sig"]["conns"],
            "reason": d.get("reason", ""), "cost": cost, "currency": cur, "id": d["id"],
        })

    pool_rows: list[dict] = []
    for p in wasteful_pools:
        cost, cur = cost_maps.get(p["subscriptionId"], {}).get(p["id"].lower(), (0.0, "N/A"))
        sig = p["sig"] or {}
        pool_rows.append({
            "category": p["status"], "name": p["name"], "server": p["server"],
            "sub_name": p["sub_name"], "subscriptionId": p["subscriptionId"],
            "resourceGroup": p["resourceGroup"], "location": p["location"],
            "skuName": p["skuName"], "tier": p["tier"],
            "model": purchase_model(p["tier"]), "capacity": p.get("capacity"),
            "members": p["members"],
            "activity": sig.get("activity", 0.0), "writes": sig.get("writes", 0.0),
            "sessions": sig.get("sessions", 0.0),
            "reason": p.get("reason", ""), "cost": cost, "currency": cur, "id": p["id"],
        })

    recommendations = ([db_to_recommendation(c, days, window) for c in db_rows]
                       + [pool_to_recommendation(c, days, window) for c in pool_rows])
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

    metadata = {
        "script":                 SCRIPT_NAME,
        "window":                 window,
        "windowDays":             days,
        "databasesScanned":       len(dbs),
        "poolsScanned":           len(pools),
        "idleDatabases":          len(db_rows),
        "wastefulPools":          len(pool_rows),
        "recommendations":        len(recommendations),
        "estimatedMonthlySaving": round(total_save, 2),
        "currency":               currency,
        "multiCurrency":          multi_currency,
        "savingsByCurrency":      savings_by_currency,
        "excludedByGuardrail":    dict(excl_counts),
        "strict":                 strict,
        "failedSubscriptions":    failed,
    }
    LOG.log(f"SQL cleaner: {len(recommendations)} recommendation(s) "
            f"({len(db_rows)} db, {len(pool_rows)} pool), ~{total_save:.2f} {currency}/mo"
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
        description="Emit idle SQL database / empty-idle elastic pool cleanup recommendations as JSON.")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--days", type=int, default=30, help="Lookback window in days (default 30).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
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
        out = f"idle_sql_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
