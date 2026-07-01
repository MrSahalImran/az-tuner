#!/usr/bin/env python3
"""
sql_cleaner.py

Finds IDLE standalone Azure SQL databases across a tenant and recommends removal
(backup-then-delete), reporting each one's ACTUAL billed cost from Cost Management.

WHY STANDALONE SINGLE DATABASES
-------------------------------
Azure SQL bills the DATABASE (Microsoft.Sql/servers/databases) or the elastic POOL,
never the logical server (which is a free endpoint). Deleting an idle database that
lives in an elastic pool saves nothing (you still pay for the pool), so the single-DB
scan is scoped to STANDALONE single databases only:
  * elasticPoolId IS NULL            (not a pool member)
  * kind not 'datawarehouse'         (Synapse is pause-not-delete, different signals)
  * excludes 'master' system DBs and Managed Instances (different resource type)

ELASTIC POOLS (analysed at the POOL — Azure bills the pool, not its members)
---------------------------------------------------------------------------
A pool wastes money differently from a single DB; the unit of spend is the pool:
  EMPTY : 0 member databases -> the pool's capacity is 100% wasted -> delete the pool
  IDLE  : has members but the pool shows ~no work over the window
          (activity < IDLE%, writes < IDLE%) -> consolidate members out & delete,
          or downsize the pool
Pool metrics differ from databases (NO connection_successful; DTU pools expose
dtu_consumption_percent, vCore pools do not), so pools use their own metric set.

HOW "IDLE" IS DECIDED  (Azure has no request/CRUD metric, so we read its footprint)
-----------------------------------------------------------------------------------
Per database, over the trailing window (default 30d, daily grain) from Azure Monitor:
  activity = max( dtu_consumption_percent , cpu_percent , app_cpu_percent )   # any work
  writes   = log_write_percent (max)                                          # the C/U/D
  sessions = sessions_count (max)                                             # presence
  conns    = connection_successful (total)                                    # corroboration

  DEAD : sessions==0 AND conns==0 AND activity<1% AND writes<1%   (nobody ever touched it)
  IDLE : activity<5% AND writes<1% AND sessions<5                 (connected, no real work)
  ACTIVE: otherwise -> not reported

Connections alone lie (pool churn inflates them; few sessions can still be busy), so the
decision leads with activity + writes, with sessions/connections as corroboration.

GUARDRAILS (so we never recommend deleting something live or critical)
----------------------------------------------------------------------
  TOO_NEW        : created within the window -> not enough history
  GEO_SECONDARY  : a geo-replication / failover secondary (shows ~0 use by design;
                   deleting it breaks DR) -> excluded via `az sql db replica list-links`
  DR_CHECK_FAILED: the replica-link check itself failed -> can't rule out a DR
                   secondary, so fail SAFE and exclude (never recommend deleting an
                   unknown DR role)
  NO_DATA        : no metrics emitted in the window -> never infer idle from absence
  METRICS_ERROR  : metric fetch failed -> excluded

ACTION
------
  Idle (DEAD/IDLE) -> recommend BACPAC export -> verify -> delete, ranked by actual cost.

GENERIC / MULTI-CLIENT
----------------------
  No hardcoded subscriptions/tiers/thresholds. Uses whatever az session is active.
  --config-dir ~/.eptura  runs against that client's isolated Azure CLI config dir.

USAGE
-----
  python3 sql_cleaner.py --config-dir ~/.eptura            # full tenant scan
  python3 sql_cleaner.py --config-dir ~/.eptura --test     # single (richest) sub, fast
  python3 sql_cleaner.py --config-dir ~/.eptura --sub "UK_PaaS_Production"
  python3 sql_cleaner.py --config-dir ~/.eptura --days 30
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
MAX_METRIC_WORKERS = 10   # parallel Azure Monitor metric fetches
MAX_GUARD_WORKERS  = 8    # parallel replica-link (geo-secondary) checks
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM   = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM      = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MONITOR_RPM     = 240     # be gentle on the Monitor data plane
MAX_RETRIES     = 6
RETRY_BASE_SEC  = 15.0

# ── Idle thresholds (percent of the database's own limit) ────────────────────
DEAD_PCT          = 1.0   # below this == effectively zero activity / writes
IDLE_ACTIVITY_PCT = 5.0   # peak activity below this == no real work
IDLE_WRITE_PCT    = 1.0   # peak log-write below this == no C/U/D
IDLE_SESSIONS_MAX = 5     # peak concurrent sessions below this == lightly/un-used

# Metrics are pulled in ONE call per DB, but the set MUST match the purchase model:
# Azure rejects the ENTIRE call with BadRequest if *any* requested metric is invalid
# for that resource. The valid activity metric is mutually exclusive by model:
#   DTU (Basic/Standard/Premium) -> dtu_consumption_percent  (app_cpu_percent is INVALID here)
#   vCore serverless (GP_S_…)    -> app_cpu_percent           (dtu_consumption_percent INVALID)
#   vCore provisioned (GP_…)     -> none extra; cpu_percent (in BASE) is the activity signal
# BASE_METRICS are valid for EVERY SQL DB model, so they double as a safe fallback.
BASE_METRICS = [
    "cpu_percent", "log_write_percent", "sessions_count", "connection_successful",
]
# Elastic POOLS expose a different metric set — notably NO connection_successful, and
# dtu_consumption_percent only on DTU pools (same per-model rule as databases).
POOL_BASE_METRICS = ["cpu_percent", "log_write_percent", "sessions_count"]
# ─────────────────────────────────────────────────────────────────────────────

# Per-client az session isolation (AZURE_CONFIG_DIR). Set once at startup before
# threads spawn, then read-only — safe to share across threads.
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
        print(f"ERROR: no active Azure session {where}.")
        print("       Log in first, then re-run. For an isolated client session:")
        print("         AZURE_CONFIG_DIR=~/.eptura az login")
        print("       …then run this script with: --config-dir ~/.eptura")
        if stderr:
            print(f"       ({stderr[:160]})")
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


def get_subscriptions() -> list[dict]:
    result = az(["account", "list", "--all"])
    return [s for s in (result or []) if s.get("state") == "Enabled"]


# ── Discovery (Resource Graph: one paged query, tenant-wide) ──────────────────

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


# Elastic pools (one row per pool) and a member-count rollup (databases per pool).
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
    """All standalone single databases (tenant-wide)."""
    return graph_all(GRAPH_QUERY)


def discover_pools() -> list[dict]:
    """All elastic pools (tenant-wide)."""
    return graph_all(POOL_QUERY)


def pool_member_counts() -> dict[str, int]:
    """{pool_resource_id_lower: member_database_count} (pools absent here have 0)."""
    return {r["poolId"]: r["members"] for r in graph_all(MEMBER_QUERY)}


# ── Phase 2: metrics + classification ─────────────────────────────────────────

def _agg(metric_obj: dict, field: str, how: str) -> tuple[float, int]:
    """Return (value, datapoint_count) for one metric's first timeseries."""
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
    """One Azure Monitor call -> {metric_name: metric_obj}. None on failure.

    The metric set is model-specific (Azure 400s the WHOLE call on any invalid metric),
    so we retry with a universally-valid `fallback` set before giving up.
    """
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
    """The metric set valid for this DB's purchase model (see BASE_METRICS note)."""
    if purchase_model(db["tier"]) == "DTU":
        return BASE_METRICS + ["dtu_consumption_percent"]
    if compute_tier(db["skuName"]) == "Serverless":
        return BASE_METRICS + ["app_cpu_percent"]
    return BASE_METRICS  # vCore provisioned: cpu_percent is the activity signal


def fetch_signals(db: dict, start_iso: str, end_iso: str) -> dict | None:
    """One Azure Monitor call -> the idle signals for a database. None on failure."""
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


def classify(sig: dict | None) -> tuple[str, str]:
    """Return (status, reason). status in DEAD/IDLE/ACTIVE/NO_DATA/METRICS_ERROR."""
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    if sig["coverage"] == 0:
        return "NO_DATA", "no metrics emitted in window"

    a, w, s, c = sig["activity"], sig["writes"], sig["sessions"], sig["conns"]
    if s == 0 and c == 0 and a < DEAD_PCT and w < DEAD_PCT:
        return "DEAD", "0 sessions, 0 connections, ~0% activity/writes"
    if a < IDLE_ACTIVITY_PCT and w < IDLE_WRITE_PCT and s < IDLE_SESSIONS_MAX:
        return "IDLE", f"activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"
    return "ACTIVE", f"activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"


# ── Elastic pools (analysed at the pool, since Azure bills the pool) ───────────

def pool_metrics_for(pool: dict) -> list[str]:
    """Pool metric set by purchase model (DTU pools add dtu_consumption_percent)."""
    if purchase_model(pool["tier"]) == "DTU":
        return POOL_BASE_METRICS + ["dtu_consumption_percent"]
    return POOL_BASE_METRICS  # vCore pool: cpu_percent is the activity signal


def fetch_pool_signals(pool: dict, start_iso: str, end_iso: str) -> dict | None:
    """One Azure Monitor call -> idle signals for an elastic pool. None on failure."""
    by_name = _metrics_raw(pool["id"], pool_metrics_for(pool), POOL_BASE_METRICS,
                           start_iso, end_iso)
    if by_name is None:
        return None

    def mx(name): return _agg(by_name.get(name, {}), "maximum", "max")

    cpu_max, n1   = mx("cpu_percent")
    dtu_max, n2   = mx("dtu_consumption_percent")
    write_max, n3 = mx("log_write_percent")
    sess_max, n4  = mx("sessions_count")
    return {
        "activity": max(cpu_max, dtu_max),   # pool CPU (vCore) or blended DTU (DTU pool)
        "writes":   write_max,
        "sessions": sess_max,
        "coverage": max(n1, n2, n3, n4),
    }


def classify_pool(members: int, sig: dict | None) -> tuple[str, str]:
    """Return (status, reason). status in EMPTY/IDLE/ACTIVE/NO_DATA/METRICS_ERROR.

    EMPTY (0 members) is decided WITHOUT metrics — an empty pool is 100% wasted
    regardless of utilisation, so we never even fetch signals for it.
    """
    if members == 0:
        return "EMPTY", "0 databases — pool capacity is 100% wasted"
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    if sig["coverage"] == 0:
        return "NO_DATA", "no metrics emitted in window"
    a, w, s = sig["activity"], sig["writes"], sig["sessions"]
    # NB: sessions are intentionally NOT a classification input for pools — at the
    # pool level they count connection-pool keepalives across all members (not work),
    # so a busy-looking session count with ~0 CPU/DTU/writes is exactly an idle pool.
    # We still surface the count for transparency.
    if a < IDLE_ACTIVITY_PCT and w < IDLE_WRITE_PCT:
        return "IDLE", f"{members} member(s), activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"
    return "ACTIVE", f"{members} member(s), activity {a:.1f}%, writes {w:.1f}%, sessions {int(s)}"


def is_geo_secondary(db: dict) -> bool | None:
    """True if this DB is a geo-replication/failover secondary (exclude from delete)."""
    links = az(["sql", "db", "replica", "list-links",
                "--resource-group", db["resourceGroup"],
                "--server", db["server"], "--name", db["name"]],
               subscription_id=db["subscriptionId"], quiet=True)
    if links is None:
        return None  # unknown — couldn't determine
    for link in links:
        if "secondary" in (link.get("role") or "").lower():
            return True
    return False


# ── Cost Management (one grouped call per subscription) ───────────────────────

def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for every SQL DB."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            # Cost Management types SQL *database* meters as ResourceType
            # 'microsoft.sql/servers' (the server), even though their ResourceId still
            # drills down to /databases/<name>. Filtering by '.../servers/databases'
            # therefore matches NOTHING — we must filter by the server type and match
            # the per-database ResourceId ourselves below.
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In",
                "values": ["Microsoft.Sql/servers", "microsoft.sql/servers"],
            }},
        },
    }
    result = az(
        ["rest", "--method", "POST",
         # az rest does not reliably set Content-Type for --body; without it the API
         # 415s ("no Content-Type header") and we'd silently price 0 databases.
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


# ── Excel ─────────────────────────────────────────────────────────────────────

_BLUE  = "1F4E79"
_RED   = "FFC7CE"   # DEAD
_AMBER = "FFE0B2"   # IDLE
_GREY  = "D9D9D9"   # excluded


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


def _widths(ws, ws_widths):
    for i, w in enumerate(ws_widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


def build_excel(account, days, idle, pools, excluded, total_scanned, pools_scanned, output_path):
    wb = openpyxl.Workbook()
    factor = 365.0 / days
    total_cost = sum(c["cost"] for c in idle)
    currency = next((c["currency"] for c in idle if c["currency"] not in ("N/A", "")), "N/A")
    pool_cost = sum(c["cost"] for c in pools)
    pool_currency = next((c["currency"] for c in pools if c["currency"] not in ("N/A", "")), currency)

    # Sheet 1: Summary
    ws = wb.active
    ws.title = "Summary"
    ws.append(["Idle SQL Database & Elastic Pool Report"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append(["Generated", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])
    ws.append(["Tenant ID", account.get("tenantId", "")])
    ws.append(["Active account", account.get("name", "")])
    ws.append(["Window", f"Last {days} days"])
    ws.append([])
    ws.append(["STANDALONE DATABASES", ""])
    ws.append(["Standalone DBs scanned", total_scanned])
    ws.append(["Idle (deletable) databases", len(idle)])
    ws.append(["  DEAD (0 sessions/conns)", sum(1 for c in idle if c["category"] == "DEAD")])
    ws.append(["  IDLE (no real work)", sum(1 for c in idle if c["category"] == "IDLE")])
    ws.append([f"Idle DB cost (last {days}d)", round(total_cost, 2), currency])
    ws.append(["Projected DB annual savings", round(total_cost * factor, 2), currency])
    ws.append([])
    ws.append(["ELASTIC POOLS", ""])
    ws.append(["Pools scanned", pools_scanned])
    ws.append(["Wasteful pools", len(pools)])
    ws.append(["  EMPTY (0 databases)", sum(1 for c in pools if c["category"] == "EMPTY")])
    ws.append(["  IDLE (no real work)", sum(1 for c in pools if c["category"] == "IDLE")])
    ws.append([f"Pool cost (last {days}d)", round(pool_cost, 2), pool_currency])
    ws.append(["Projected pool annual savings", round(pool_cost * factor, 2), pool_currency])
    ws.append([])
    ws.append(["Excluded by guardrails", len(excluded)])
    _widths(ws, [40, 22, 12])

    # Sheet 2: Idle databases (the recommendations)
    ws2 = wb.create_sheet("Idle Databases")
    ws2.append(["Category", "Subscription", "Resource Group", "Server", "Database",
                "Location", "SKU", "Tier", "Model", "Compute",
                "Activity% max", "Writes% max", "Sessions max", "Conns total",
                f"Cost ({days}d)", "Annual Cost", "Currency", "Recommendation", "Resource ID"])
    _header(ws2)
    for c in sorted(idle, key=lambda x: -x["cost"]):
        ws2.append([c["category"], c["sub_name"], c["resourceGroup"], c["server"], c["name"],
                    c["location"], c["skuName"], c["tier"], c["model"], c["compute"],
                    round(c["activity"], 1), round(c["writes"], 1), int(c["sessions"]), int(c["conns"]),
                    round(c["cost"], 2), round(c["cost"] * factor, 2), c["currency"],
                    "BACPAC export -> verify -> delete", c["id"]])
        _row_fill(ws2, ws2.max_row, PatternFill("solid", fgColor=_RED if c["category"] == "DEAD" else _AMBER))
    _widths(ws2, [10, 26, 24, 22, 28, 14, 16, 14, 7, 12, 12, 11, 12, 11, 12, 13, 9, 32, 80])
    ws2.freeze_panes = "A2"
    if ws2.max_row > 1:
        ws2.auto_filter.ref = ws2.dimensions

    # Sheet 3: Idle & Empty Pools (the pool recommendations)
    wsp = wb.create_sheet("Idle & Empty Pools")
    wsp.append(["Category", "Subscription", "Resource Group", "Server", "Pool",
                "Location", "SKU", "Tier", "Model", "Capacity", "Members",
                "Activity% max", "Writes% max", "Sessions max",
                f"Cost ({days}d)", "Annual Cost", "Currency", "Recommendation", "Resource ID"])
    _header(wsp)
    for c in sorted(pools, key=lambda x: -x["cost"]):
        wsp.append([c["category"], c["sub_name"], c["resourceGroup"], c["server"], c["name"],
                    c["location"], c["skuName"], c["tier"], c["model"], c.get("capacity"), c["members"],
                    round(c["activity"], 1), round(c["writes"], 1), int(c["sessions"]),
                    round(c["cost"], 2), round(c["cost"] * factor, 2), c["currency"],
                    c["recommendation"], c["id"]])
        _row_fill(wsp, wsp.max_row, PatternFill("solid", fgColor=_RED if c["category"] == "EMPTY" else _AMBER))
    _widths(wsp, [10, 26, 24, 22, 28, 14, 16, 14, 7, 9, 8, 12, 11, 12, 12, 13, 9, 44, 80])
    wsp.freeze_panes = "A2"
    if wsp.max_row > 1:
        wsp.auto_filter.ref = wsp.dimensions

    # Sheet 4: Excluded (transparency — what we skipped and why)
    ws3 = wb.create_sheet("Excluded")
    ws3.append(["Reason", "Subscription", "Server", "Database", "SKU", "Tier", "Detail", "Resource ID"])
    _header(ws3)
    for c in sorted(excluded, key=lambda x: (x["reason"], x["sub_name"])):
        ws3.append([c["reason"], c["sub_name"], c["server"], c["name"],
                    c["skuName"], c["tier"], c["detail"], c["id"]])
        _row_fill(ws3, ws3.max_row, PatternFill("solid", fgColor=_GREY))
    _widths(ws3, [16, 26, 22, 28, 16, 14, 40, 80])
    ws3.freeze_panes = "A2"
    if ws3.max_row > 1:
        ws3.auto_filter.ref = ws3.dimensions

    wb.save(output_path)
    LOG.log(f"Excel saved → {output_path}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Find idle standalone Azure SQL databases + empty/idle elastic pools and their cost.")
    p.add_argument("--test", action="store_true", help="Run on a SINGLE (richest) subscription — fast check.")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--days", type=int, default=30, help="Lookback window in days (default 30).")
    p.add_argument("--output", default=None, help="Output .xlsx path (auto-named if omitted).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Path to a client's isolated Azure CLI config dir (e.g. ~/.eptura).")
    return p.parse_args()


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
        LOG.log("Using default Azure CLI session (no --config-dir).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")
    ensure_graph_extension()

    now = datetime.now(timezone.utc)
    start_dt = now - timedelta(days=args.days)
    start_iso, end_iso = start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ")
    start_date, end_date = start_dt.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")
    LOG.log(f"Window: {start_date} → {end_date} ({args.days} days)")

    sub_name_by_id = {s["id"]: s["name"] for s in get_subscriptions()}

    # ── Phase 1: discovery (standalone databases + elastic pools) ─────────────
    LOG.log("\n=== Phase 1: Discovery (Resource Graph) ===")
    dbs = discover_databases()
    pools = discover_pools()
    members = pool_member_counts()
    for r in dbs + pools:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])

    # One subscription filter, applied to BOTH databases and pools.
    if args.sub:
        key = args.sub.lower()
        def _match(r): return key in r["sub_name"].lower() or key == r["subscriptionId"].lower()
        dbs   = [d for d in dbs if _match(d)]
        pools = [p for p in pools if _match(p)]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for r in dbs + pools:          # rank by DB + pool count so test exercises both paths
            counts[r["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            dbs   = [d for d in dbs if d["subscriptionId"] == richest]
            pools = [p for p in pools if p["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")

    empty_n = sum(1 for p in pools if members.get(p["id"].lower(), 0) == 0)
    LOG.log(f"Phase 1 done — {len(dbs)} standalone database(s), "
            f"{len(pools)} elastic pool(s) ({empty_n} empty) to scan")
    if not dbs and not pools:
        print("No standalone databases or elastic pools found.")
        sys.exit(0)

    # ── Phase 2: metrics + classification ─────────────────────────────────────
    LOG.log(f"\n=== Phase 2: Metrics ({MAX_METRIC_WORKERS} parallel) ===")
    idle: list[dict] = []
    excluded: list[dict] = []
    done = 0
    done_lock = threading.Lock()

    def scan(db: dict) -> dict:
        nonlocal done
        sig = fetch_signals(db, start_iso, end_iso)
        status, reason = classify(sig)
        with done_lock:
            done += 1
            if done % 25 == 0 or done == len(dbs):
                LOG.log(f"  scanned {done}/{len(dbs)}")
        return {**db, "status": status, "reason": reason, "sig": sig}

    with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
        scanned = [f.result() for f in as_completed([ex.submit(scan, d) for d in dbs])]

    # Age guardrail + split idle candidates from active/excluded
    idle_candidates: list[dict] = []
    for d in scanned:
        base = {"id": d["id"], "name": d["name"], "server": d["server"],
                "sub_name": d["sub_name"], "subscriptionId": d["subscriptionId"],
                "resourceGroup": d["resourceGroup"], "location": d["location"],
                "skuName": d["skuName"], "tier": d["tier"]}
        if d["status"] in ("NO_DATA", "METRICS_ERROR"):
            excluded.append({**base, "reason": d["status"], "detail": d["reason"]})
            continue
        if d["status"] == "ACTIVE":
            continue
        # DEAD / IDLE -> apply age guardrail
        created = (d.get("creationDate") or "").replace("Z", "+00:00")
        try:
            if created and datetime.fromisoformat(created) > start_dt:
                excluded.append({**base, "reason": "TOO_NEW",
                                 "detail": f"created {d['creationDate']} (within window)"})
                continue
        except ValueError:
            pass
        idle_candidates.append({**d, **base})

    LOG.log(f"Phase 2 done — {len(idle_candidates)} idle candidate(s), "
            f"{len(excluded)} excluded so far")

    # ── Phase 2b: geo-secondary guardrail (idle candidates only) ──────────────
    if idle_candidates:
        LOG.log(f"\n=== Phase 2b: Geo-secondary check ({MAX_GUARD_WORKERS} parallel) ===")
        survivors: list[dict] = []
        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = {ex.submit(is_geo_secondary, d): d for d in idle_candidates}
            for fut in as_completed(futs):
                d = futs[fut]
                sec = fut.result()
                if sec is False:
                    survivors.append(d)
                    continue
                # sec is True  -> confirmed DR secondary; deleting it breaks DR.
                # sec is None   -> couldn't determine the role; for a DELETE tool an
                #                  unknown DR status MUST fail safe (exclude), never
                #                  fall through to "recommend deletion".
                reason = "GEO_SECONDARY" if sec is True else "DR_CHECK_FAILED"
                detail = ("geo-replication/failover secondary" if sec is True
                          else "could not determine DR role — excluded (fail-safe)")
                excluded.append({"id": d["id"], "name": d["name"], "server": d["server"],
                                 "sub_name": d["sub_name"], "skuName": d["skuName"],
                                 "tier": d["tier"], "reason": reason, "detail": detail})
        idle_candidates = survivors
        LOG.log(f"Phase 2b done — {len(idle_candidates)} idle after DR exclusion")

    # ── Phase 2p: elastic pools (empty needs no metrics; others get metrics) ──
    wasteful_pools: list[dict] = []   # EMPTY or IDLE -> recommend
    if pools:
        LOG.log(f"\n=== Phase 2p: Elastic pools ({MAX_METRIC_WORKERS} parallel) ===")
        pdone = 0
        pdone_lock = threading.Lock()

        def scan_pool(pool: dict) -> dict:
            nonlocal pdone
            n = members.get(pool["id"].lower(), 0)
            sig = None if n == 0 else fetch_pool_signals(pool, start_iso, end_iso)
            status, reason = classify_pool(n, sig)
            with pdone_lock:
                pdone += 1
                if pdone % 25 == 0 or pdone == len(pools):
                    LOG.log(f"  scanned {pdone}/{len(pools)}")
            return {**pool, "members": n, "status": status, "reason": reason, "sig": sig}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned_pools = [f.result() for f in as_completed([ex.submit(scan_pool, p) for p in pools])]

        for p in scanned_pools:
            pbase = {"id": p["id"], "name": p["name"], "server": p["server"],
                     "sub_name": p["sub_name"], "skuName": p["skuName"], "tier": p["tier"]}
            if p["status"] in ("NO_DATA", "METRICS_ERROR"):
                excluded.append({**pbase, "reason": p["status"], "detail": f"pool: {p['reason']}"})
                continue
            if p["status"] == "ACTIVE":
                continue
            # EMPTY / IDLE -> apply the same age guardrail as databases
            created = (p.get("creationDate") or "").replace("Z", "+00:00")
            try:
                if created and datetime.fromisoformat(created) > start_dt:
                    excluded.append({**pbase, "reason": "TOO_NEW",
                                     "detail": f"pool created {p['creationDate']} (within window)"})
                    continue
            except ValueError:
                pass
            wasteful_pools.append(p)
        LOG.log(f"Phase 2p done — {len(wasteful_pools)} wasteful pool(s) "
                f"(EMPTY {sum(1 for p in wasteful_pools if p['status']=='EMPTY')}, "
                f"IDLE {sum(1 for p in wasteful_pools if p['status']=='IDLE')})")

    # ── Phase 3: cost ─────────────────────────────────────────────────────────
    subs_with = sorted({d["subscriptionId"] for d in idle_candidates}
                       | {p["subscriptionId"] for p in wasteful_pools})
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if subs_with:
        LOG.log(f"\n=== Phase 3: Cost — 1 grouped call × {len(subs_with)} sub(s) ===")
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_cost_map(sid, start_date, end_date)
            with lock:
                cost_maps[sid] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sid, sid)[:30]}] {len(cmap)} resource(s) priced")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            for fut in as_completed([ex.submit(fetch_cost, s) for s in subs_with]):
                fut.result()

    # Assemble idle database records
    for d in idle_candidates:
        cost, cur = cost_maps.get(d["subscriptionId"], {}).get(d["id"].lower(), (0.0, "N/A"))
        idle.append({
            "category": d["status"], "name": d["name"], "server": d["server"],
            "sub_name": d["sub_name"], "resourceGroup": d["resourceGroup"],
            "location": d["location"], "skuName": d["skuName"], "tier": d["tier"],
            "model": purchase_model(d["tier"]), "compute": compute_tier(d["skuName"]),
            "activity": d["sig"]["activity"], "writes": d["sig"]["writes"],
            "sessions": d["sig"]["sessions"], "conns": d["sig"]["conns"],
            "cost": cost, "currency": cur, "id": d["id"],
        })

    # Assemble wasteful-pool records (EMPTY pools have no metrics -> zeroed signals)
    pool_rows: list[dict] = []
    for p in wasteful_pools:
        cost, cur = cost_maps.get(p["subscriptionId"], {}).get(p["id"].lower(), (0.0, "N/A"))
        sig = p["sig"] or {}
        pool_rows.append({
            "category": p["status"], "name": p["name"], "server": p["server"],
            "sub_name": p["sub_name"], "resourceGroup": p["resourceGroup"],
            "location": p["location"], "skuName": p["skuName"], "tier": p["tier"],
            "model": purchase_model(p["tier"]), "capacity": p.get("capacity"),
            "members": p["members"],
            "activity": sig.get("activity", 0.0), "writes": sig.get("writes", 0.0),
            "sessions": sig.get("sessions", 0.0),
            "cost": cost, "currency": cur, "id": p["id"],
            "recommendation": ("Delete empty pool (0 databases)" if p["status"] == "EMPTY"
                               else "Members idle — consolidate out & delete, or downsize"),
        })

    # ── Output ────────────────────────────────────────────────────────────────
    factor = 365.0 / args.days
    total_cost = sum(c["cost"] for c in idle)
    currency = next((c["currency"] for c in idle if c["currency"] not in ("N/A", "")), "N/A")

    pool_cost = sum(c["cost"] for c in pool_rows)
    pool_currency = next((c["currency"] for c in pool_rows if c["currency"] not in ("N/A", "")), currency)

    LOG.log(f"\n{'='*72}")
    LOG.log(f"Standalone DBs scanned     : {len(dbs)}")
    LOG.log(f"Idle (deletable)           : {len(idle)}  "
            f"(DEAD {sum(1 for c in idle if c['category']=='DEAD')}, "
            f"IDLE {sum(1 for c in idle if c['category']=='IDLE')})")
    LOG.log(f"Idle cost (last {args.days}d)    : {total_cost:.2f} {currency}")
    LOG.log(f"Projected annual savings   : {total_cost*factor:.2f} {currency}")
    LOG.log(f"{'-'*72}")
    LOG.log(f"Elastic pools scanned      : {len(pools)}")
    LOG.log(f"Wasteful pools             : {len(pool_rows)}  "
            f"(EMPTY {sum(1 for c in pool_rows if c['category']=='EMPTY')}, "
            f"IDLE {sum(1 for c in pool_rows if c['category']=='IDLE')})")
    LOG.log(f"Pool cost (last {args.days}d)    : {pool_cost:.2f} {pool_currency}")
    LOG.log(f"Pool annual savings        : {pool_cost*factor:.2f} {pool_currency}")
    LOG.log(f"{'-'*72}")
    LOG.log(f"Excluded by guardrails     : {len(excluded)}")

    tenant = (account.get("tenantId") or "tenant")[:8]
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    tag = "TEST_" if (args.test or args.sub) else ""
    client = os.path.basename(os.path.normpath(_AZURE_CONFIG_DIR)).lstrip(".") if _AZURE_CONFIG_DIR else tenant
    out = args.output or f"idle_sql_{tag}{client}_{ts}.xlsx"
    build_excel(account, args.days, idle, pool_rows, excluded, len(dbs), len(pools), out)

    top = sorted(idle, key=lambda x: -x["cost"])[:25]
    if top:
        LOG.log("")
        LOG.log(f"{'Cat':<5} {'Database':<32} {'SKU':<16} {'Act%':>5} {'Wr%':>5} {'Sess':>5} {'Cost':>9}  Sub")
        LOG.log("-" * 104)
        for c in top:
            LOG.log(f"{c['category']:<5} {c['name'][:32]:<32} {c['skuName'][:16]:<16} "
                    f"{c['activity']:>5.1f} {c['writes']:>5.1f} {int(c['sessions']):>5} "
                    f"{c['cost']:>9.2f}  {c['sub_name'][:28]}")

    ptop = sorted(pool_rows, key=lambda x: -x["cost"])[:25]
    if ptop:
        LOG.log("")
        LOG.log(f"{'Cat':<6} {'Pool':<32} {'SKU':<14} {'Memb':>4} {'Act%':>5} {'Cost':>9}  Sub")
        LOG.log("-" * 100)
        for c in ptop:
            LOG.log(f"{c['category']:<6} {c['name'][:32]:<32} {c['skuName'][:14]:<14} "
                    f"{c['members']:>4} {c['activity']:>5.1f} {c['cost']:>9.2f}  {c['sub_name'][:28]}")


if __name__ == "__main__":
    main()
