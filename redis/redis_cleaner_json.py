#!/usr/bin/env python3
"""
redis_cleaner_json.py

Finds UNUSED / IDLE Azure Cache for Redis instances across a tenant and emits a
single recommendation CATEGORY in the shared FinOps JSON shape — one
recommendation per cache. This is the Azure sibling of the AWS ElastiCache
"unused cluster" cleaner, and follows the SAME output contract as
sql_cleaner_json.py / lb_cleaner_json.py:
  * produces JSON only (no Excel),
  * rolling LAST-30-DAYS cost window from the run date (via --days); metric
    idle window default 30d (via --lookback-days), capped at platform retention,
  * supports --category-json-output for a combining wrapper,
  * tracks per-subscription failures in category metadata (use --strict to abort),
  * region emitted as the ARM code (e.g. "uksouth"); `action` is a top-level field.

CATEGORY
--------
  factorKey = "cleaner_redis_database"

RESOURCE TYPES COVERED
----------------------
  microsoft.cache/redis            Basic / Standard / Premium (classic)
  microsoft.cache/redisEnterprise  Enterprise / Enterprise Flash / Managed Redis

IDLE SIGNAL (mirrors the AWS engine)
------------------------------------
  Azure Cache for Redis exposes `getcommands` (Gets) and `setcommands` (Sets)
  as Azure Monitor metrics on BOTH resource types — the direct analog of AWS's
  GetTypeCmds / SetTypeCmds. A cache is only flagged when BOTH read (GET) and
  write (SET) commands show no activity, so read-heavy / write-heavy workloads
  are not false-positived.

  NOTE: an idle cache still emits baseline `connectedclients` and
  `totalcommandsprocessed` (health probes, replication, internal ops), so those
  are used ONLY for liveness/coverage — never for the idle decision. This
  matches AWS keying on GET/SET rather than "all commands".

PER-RESOURCE CLASSIFICATION
---------------------------
  UNUSED  0 GET and 0 SET across the whole metric window                  HIGH
  IDLE    had GET/SET earlier, but none for >= --unused-for-days          MEDIUM
  (ACTIVE caches are not emitted.)

GUARDRAILS (excluded, never recommended): TOO_NEW / INSUFFICIENT_HISTORY,
GEO_SECONDARY, DR_CHECK_FAILED, NO_DATA, METRICS_ERROR — surfaced as counts in
category metadata. Protective/IaC tags and resource locks downgrade a candidate
to a KEEP/REVIEW veto rather than a delete.

USAGE
-----
  AZURE_CONFIG_DIR=~/.eptura az login
  python3 redis_cleaner_json.py --config-dir ~/.eptura            # envelope JSON
  python3 redis_cleaner_json.py --test
  python3 redis_cleaner_json.py --category-json-output redis.json  # category only (wrapper)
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
FACTOR_KEY = "cleaner_redis_database"
SCRIPT_NAME = "redis_cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_METRIC_WORKERS = 10   # parallel Azure Monitor metric fetches
MAX_GUARD_WORKERS  = 8    # parallel geo-replication checks
MAX_COST_WORKERS   = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM   = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM      = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MONITOR_RPM     = 240     # be gentle on the Monitor data plane
MAX_RETRIES     = 6
RETRY_BASE_SEC  = 15.0

# ── Idle window knobs ────────────────────────────────────────────────────────
METRIC_RETENTION_DAYS = 90   # platform-metric retention ceiling for P1D rollups
MIN_HISTORY_DAYS      = 7     # need at least this many days of metric history to judge

# getcommands / setcommands drive the idle decision; totalcommandsprocessed and
# connectedclients are context / liveness only (an idle cache still emits them).
# cacheRead / cacheWrite (network bytes) catch the pub/sub / streams blind spot:
# PUBLISH/SUBSCRIBE and XADD/XREAD move bytes but never register as GET or SET,
# and Azure exposes no pub/sub-specific metric — see NONGETSET_REVIEW_BYTES_PER_DAY.
CORE_METRICS = ["getcommands", "setcommands", "totalcommandsprocessed",
                "connectedclients", "cacheRead", "cacheWrite"]

# A candidate with 0 GET/SET that still moves at least this many bytes/day of cache
# I/O is NOT safely "unused" — it may be serving pub/sub or streams. Above this
# threshold the verdict is downgraded to review (not auto-delete). Health probes
# and write-less replication move almost no payload, so bytes/day cleanly separates
# a live pub/sub cache from a dead one. Override with --nongetset-review-mb.
NONGETSET_REVIEW_BYTES_PER_DAY = 50 * 1024 * 1024   # 50 MB/day

# Tags that mean "leave it alone" (hard veto) and "managed by code" (hard veto).
PROTECT_TAG_TOKENS = {
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover",
}
IAC_TAG_TOKENS = {"terraform", "bicep", "pulumi", "iac", "managed-by", "managedby", "arm-template"}
NOTE_TAG_KEYS = {"owner", "team", "costcenter", "cost-center", "env", "environment"}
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

# NOTE: `kind` is a reserved Resource Graph column, so the tier literal is
# projected as `cacheKind` and renamed to `kind` in discover_caches(). Classic
# Azure Cache for Redis stores its SKU under `properties.sku` (NOT the top-level
# `sku` object most resources use); Redis Enterprise uses the top-level `sku`.
CLASSIC_QUERY = """
resources
| where type =~ 'microsoft.cache/redis'
| project id, name, subscriptionId, resourceGroup, location,
          cacheKind = 'Classic',
          skuName  = tostring(properties.sku.name),
          skuFamily = tostring(properties.sku.family),
          skuCapacity = toint(properties.sku.capacity),
          shardCount = toint(properties.shardCount),
          replicasPerPrimary = toint(coalesce(properties.replicasPerPrimary, properties.replicasPerMaster)),
          redisVersion = tostring(properties.redisVersion),
          provisioningState = tostring(properties.provisioningState),
          tags
"""

ENTERPRISE_QUERY = """
resources
| where type =~ 'microsoft.cache/redisenterprise'
| project id, name, subscriptionId, resourceGroup, location,
          cacheKind = 'Enterprise',
          skuName  = tostring(sku.name),
          skuFamily = '',
          skuCapacity = toint(sku.capacity),
          shardCount = 0,
          replicasPerPrimary = 0,
          redisVersion = tostring(properties.redisVersion),
          provisioningState = tostring(properties.provisioningState),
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


def discover_caches(do_classic: bool, do_enterprise: bool) -> list[dict]:
    caches: list[dict] = []
    if do_classic:
        caches += graph_all(CLASSIC_QUERY)
    if do_enterprise:
        caches += graph_all(ENTERPRISE_QUERY)
    for r in caches:
        r["kind"] = r.pop("cacheKind", "Classic")     # `kind` is reserved in Resource Graph
    return caches


# ── Metrics + classification ──────────────────────────────────────────────────

def _daily_series(metric_obj: dict, field: str) -> list[tuple[str, float]]:
    """Return [(timeStamp, value)] for buckets where `field` is present."""
    ts = metric_obj.get("timeseries") or []
    if not ts:
        return []
    data = ts[0].get("data") or []
    out: list[tuple[str, float]] = []
    for d in data:
        v = d.get(field)
        if v is not None:
            out.append((d.get("timeStamp"), float(v)))
    return out


def _last_active(series: list[tuple[str, float]]) -> datetime | None:
    """Most recent bucket timestamp whose value is > 0, as an aware datetime."""
    latest: datetime | None = None
    for ts, v in series:
        if v > 0 and ts:
            try:
                dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            except ValueError:
                continue
            if latest is None or dt > latest:
                latest = dt
    return latest


# Azure Monitor `metrics list` at P1D returns at most ~31 daily buckets per call
# and SILENTLY drops the older part of a longer window (no error). So a single
# call for a 60/90-day lookback only ever sees the most recent ~month — which for
# a cleaner is the dangerous direction (missed activity => false UNUSED). Split the
# window into <=30-day segments (a 30-day scan stays a single call) and merge.
_METRIC_CHUNK_DAYS = 30


def _parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def _metrics_raw(resource_id: str, metrics: list[str],
                 start_iso: str, end_iso: str) -> dict | None:
    start, end = _parse_iso(start_iso), _parse_iso(end_iso)

    # merged[metric_name][timeStamp] = point — keyed by bucket timestamp so an
    # overlapping chunk-boundary day is deduped, never summed twice.
    merged: dict[str, dict[str, dict]] = {}

    seg_start = start
    while seg_start < end:
        seg_end = min(seg_start + timedelta(days=_METRIC_CHUNK_DAYS), end)
        res = az(
            ["monitor", "metrics", "list",
             "--resource", resource_id,
             "--metrics", *metrics,
             "--start-time", seg_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "--end-time", seg_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "--interval", "P1D",
             "--aggregation", "Total", "Maximum"],
            is_monitor=True, quiet=True,
        )
        # Fail-safe: a dropped chunk would undercount activity, so a chunk error
        # invalidates the whole read rather than risking a false UNUSED verdict.
        if not res or "value" not in res:
            return None
        for m in res.get("value", []):
            name = m.get("name", {}).get("value")
            if not name:
                continue
            bucket = merged.setdefault(name, {})
            ts_list = m.get("timeseries") or []
            for pt in (ts_list[0].get("data") or []) if ts_list else []:
                stamp = pt.get("timeStamp")
                if stamp is not None:
                    bucket[stamp] = pt
        seg_start = seg_end

    if not merged:
        return None
    # Re-assemble into the shape _daily_series expects, buckets in time order.
    return {
        name: {"timeseries": [{"data": [points[k] for k in sorted(points)]}]}
        for name, points in merged.items()
    }


def fetch_signals(cache: dict, start_iso: str, end_iso: str, now: datetime) -> dict | None:
    """Pull GET/SET (idle decision) + total/clients (liveness/context) for one cache."""
    by_name = _metrics_raw(cache["id"], CORE_METRICS, start_iso, end_iso)
    if by_name is None:
        return None

    get_series = _daily_series(by_name.get("getcommands", {}), "total")
    set_series = _daily_series(by_name.get("setcommands", {}), "total")
    tot_series = _daily_series(by_name.get("totalcommandsprocessed", {}), "total")
    cc_series  = _daily_series(by_name.get("connectedclients", {}), "maximum")
    read_series  = _daily_series(by_name.get("cacheRead", {}), "total")
    write_series = _daily_series(by_name.get("cacheWrite", {}), "total")

    last_get = _last_active(get_series)
    last_set = _last_active(set_series)
    last_active = max([d for d in (last_get, last_set) if d], default=None)

    cov = len(tot_series)                          # days the cache reported baseline ops
    io_bytes = sum(v for _, v in read_series) + sum(v for _, v in write_series)

    return {
        "get_total":     sum(v for _, v in get_series),
        "set_total":     sum(v for _, v in set_series),
        "clients_max":   max((v for _, v in cc_series), default=0.0),
        "coverage_days": cov,
        "io_bytes_per_day": (io_bytes / cov) if cov else 0.0,  # pub/sub blind-spot signal
        "last_get":      last_get,
        "last_set":      last_set,
        "last_active":   last_active,
        "idle_days":     (now - last_active).days if last_active else None,
    }


def classify(sig: dict | None, now: datetime, window_days: int,
             unused_for_days: int, min_history: int) -> tuple[str, str]:
    if sig is None:
        return "METRICS_ERROR", "metric fetch failed"
    cov = sig["coverage_days"]
    if cov == 0:
        return "NO_DATA", "no metrics emitted in window"
    if cov < min_history:
        return "INSUFFICIENT_HISTORY", f"only {cov}d of metric history (cache likely new)"

    lg, ls = sig["last_get"], sig["last_set"]
    get_inactive = lg is None or (now - lg).days >= unused_for_days
    set_inactive = ls is None or (now - ls).days >= unused_for_days

    if get_inactive and set_inactive:
        if lg is None and ls is None:
            return "UNUSED", f"0 GET and 0 SET over the last {window_days} days"
        return "IDLE", f"no GET/SET for {sig['idle_days']} days (threshold {unused_for_days}d)"
    return "ACTIVE", f"GET/SET seen within {unused_for_days} days"


# ── Guardrails: geo-replication, tags, locks ──────────────────────────────────

def geo_guardrail(cache: dict) -> tuple[str | None, str]:
    """Detect a geo-replication secondary that must NOT be deleted.

    Returns (exclusion_reason | None, detail). Fail-safe: a check that cannot be
    completed for a cache that COULD be a secondary is excluded (DR_CHECK_FAILED).
    """
    if cache["kind"] == "Classic":
        # Only Premium classic caches can participate in linked-server geo-replication.
        if not str(cache.get("skuName", "")).lower().startswith("premium"):
            return None, ""
        links = az(["redis", "server-link", "list",
                    "--name", cache["name"], "--resource-group", cache["resourceGroup"]],
                   subscription_id=cache["subscriptionId"], quiet=True)
        if links is None:
            return "DR_CHECK_FAILED", "could not list geo links — excluded (fail-safe)"
        # ANY linked server means this cache is one half of a geo pair — deleting
        # either end breaks replication. `serverRole` on a link describes the OTHER
        # end (a primary lists its secondary and vice-versa), so role-matching would
        # protect the wrong node; the presence of a link is the reliable signal.
        if links:
            roles = ", ".join(sorted({(l.get("serverRole") or "?") for l in links}))
            return "GEO_SECONDARY", f"geo-replication pair member (linked role(s): {roles})"
        return None, ""

    # Enterprise: active geo-replication groups the database with peers. A group
    # member (primary or secondary) receives replicated writes and must be kept.
    db = az(["redisenterprise", "database", "show",
             "--cluster-name", cache["name"], "--database-name", "default",
             "--resource-group", cache["resourceGroup"]],
            subscription_id=cache["subscriptionId"], quiet=True)
    if db is None:
        # Fail-safe (matches the classic path): a failed read on a cache that COULD
        # be a geo-group member excludes it rather than risking an unsafe delete.
        return "DR_CHECK_FAILED", "could not read Enterprise geo state — excluded (fail-safe)"
    linked = ((db.get("geoReplication") or {}).get("linkedDatabases")) or []
    if len(linked) > 1:
        return "GEO_SECONDARY", "active geo-replication group member"
    return None, ""


def tags_of(resource: dict) -> dict[str, str]:
    return {str(k).lower(): str(v).lower() for k, v in (resource.get("tags") or {}).items()}


def tag_vetoes(resource: dict) -> tuple[list[str], list[str]]:
    """Return (hard_veto_reasons, info_notes) derived from a cache's tags."""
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


def get_locks(resource_id: str) -> tuple[list[str], bool]:
    """Return (lock_names, success). Best-effort; needs read on Authorization/locks."""
    result = az(["rest", "--method", "get",
                 "--url", (f"https://management.azure.com{resource_id}"
                           "/providers/Microsoft.Authorization/locks?api-version=2016-09-01")],
                quiet=True)
    if result is None:
        return [], False
    names = [l.get("name", "lock") for l in (result.get("value") or [])]
    return names, True


# ── Cost Management (one grouped call per subscription) ───────────────────────

REDIS_COST_TYPES = [
    "Microsoft.Cache/Redis", "microsoft.cache/redis",
    "Microsoft.Cache/redisEnterprise", "microsoft.cache/redisenterprise",
]


def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for every
    Redis / Redis Enterprise resource in the subscription."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In", "values": REDIS_COST_TYPES,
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


def lookup_cost(cmap: dict[str, tuple[float, str]], resource_id: str) -> tuple[float, str]:
    """Exact match first; fall back to summing child-resource rows (Enterprise bills
    the database sub-resource, whose ResourceId is <cluster-id>/databases/default)."""
    rid = resource_id.lower()
    if rid in cmap:
        return cmap[rid]
    acc, cur, found = 0.0, "N/A", False
    prefix = rid + "/"
    for k, (c, u) in cmap.items():
        if k.startswith(prefix):
            acc += c
            cur = u
            found = True
    return (round(acc, 4), cur) if found else (0.0, "N/A")


# ── SKU / helpers ─────────────────────────────────────────────────────────────

def sku_display(cache: dict) -> str:
    if cache["kind"] == "Classic":
        fam = cache.get("skuFamily") or ""
        cap = cache.get("skuCapacity")
        cap = "" if cap is None else str(cap)
        return f"{cache.get('skuName', '')} {fam}{cap}".strip()
    return cache.get("skuName", "") or "Enterprise"


def export_supported(cache: dict) -> bool:
    """RDB export (backup) before delete: Premium classic and Enterprise only.
    Basic/Standard cannot be exported/snapshotted at all."""
    if cache["kind"] == "Enterprise":
        return True
    return str(cache.get("skuName", "")).lower().startswith("premium")


def _resource_type(cache: dict) -> str:
    return "RedisEnterprise" if cache["kind"] == "Enterprise" else "RedisCache"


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


def to_recommendation(c: dict, days: int, lookback: int, unused_for: int, window: str) -> dict:
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)
    cat = c["category"]                         # UNUSED | IDLE
    confidence = "HIGH" if cat == "UNUSED" else "MEDIUM"
    vetoes = c.get("vetoes", [])
    sku = sku_display(c)
    kind = "Azure Cache for Redis" + (" Enterprise" if c["kind"] == "Enterprise" else "")
    exportable = export_supported(c)

    # Vetoed candidates become a REVIEW/KEEP rather than a delete.
    if vetoes:
        action, target, del_ids = "review_redis_cache", "review", []
    else:
        action, target, del_ids = "delete_redis_cache", "removed", [c["id"]]

    if cat == "UNUSED":
        base = (f"{kind} '{c['name']}' ({sku}) processed 0 GET and 0 SET commands over the last "
                f"{lookback} days — nothing is reading from or writing to it.")
    else:
        base = (f"{kind} '{c['name']}' ({sku}) has had no GET/SET commands for {c.get('idle_days')} "
                f"days (idle threshold {unused_for}d) over the last {lookback} days — connected but no real work.")

    if exportable:
        base += " Export (RDB) → verify → delete"
    else:
        base += f" No RDB export on the {c.get('skuName','')} tier — confirm data is disposable, then delete"
    base += (f" to recover ~{monthly:.2f} {cur}/month." if monthly > 0 else ".")
    if vetoes:
        base += f" NOTE: safety veto applies ({'; '.join(vetoes)}) — review, do not auto-delete."

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           action,
        "currentConfig": {
            "resourceType":      _resource_type(c),
            "tier":              c["kind"],
            "sku":               sku,
            "shardCount":        c.get("shardCount"),
            "getCommandsTotal":  int(c["sig"]["get_total"]),
            "setCommandsTotal":  int(c["sig"]["set_total"]),
            "connectedClientsMax": int(c["sig"]["clients_max"]),
            "lastActiveDay":     c["sig"]["last_active"].strftime("%Y-%m-%d") if c["sig"]["last_active"] else None,
            "idleDays":          c.get("idle_days"),
        },
        "recommendedConfig": {
            "targetState":        target,
            "deleteResourceIds":  del_ids,
            "backupBeforeDelete": exportable,
            "requiresReview":     True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":              SCRIPT_NAME,
            "category":            cat,
            "confidence":          confidence,
            "resourceType":        _resource_type(c),
            "tier":                c["kind"],
            "sku":                 sku,
            "resourceGroup":       c["resourceGroup"],
            "redisVersion":        c.get("redisVersion", ""),
            "getCommandsTotal":    int(c["sig"]["get_total"]),
            "setCommandsTotal":    int(c["sig"]["set_total"]),
            "nonGetSetIoMbPerDay": round(c["sig"].get("io_bytes_per_day", 0.0) / 1048576, 1),
            "lastActiveDay":       c["sig"]["last_active"].strftime("%Y-%m-%d") if c["sig"]["last_active"] else None,
            "idleDays":            c.get("idle_days"),
            "lookbackDays":        lookback,
            "unusedForDays":       unused_for,
            "exportSupported":     exportable,
            "classificationReason": c.get("reason", ""),
            "vetoes":              vetoes,
            "tagNotes":            c.get("tag_notes", []),
            "costWindowDays":      days,
            "costWindowSavings":   round(cost, 2),
            "annualizedSavings":   round(cost * 365.0 / days, 2),
            "costWindow":          window,
        },
    }


# ── Analysis ───────────────────────────────────────────────────────────────────

def analyze(args: argparse.Namespace, do_classic: bool, do_enterprise: bool,
            lookback: int, unused_for: int, strict: bool) -> tuple[list[dict], dict]:
    days = args.days
    now = datetime.now(timezone.utc)
    start_iso, end_iso, _, _, m_window = last_n_days(now, lookback)
    _, _, cost_start, cost_end, cost_window = last_n_days(now, days)
    LOG.log(f"Metric window: {m_window} | unused threshold: {unused_for}d | cost window: {days}d")

    excluded: list[dict] = []
    failed: list[dict] = []

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    sub_name_by_id = {s["id"]: s["name"] for s in subs}
    active_ids = set(sub_name_by_id)

    # ── Phase 1: discovery (Resource Graph) ──────────────────────────────────
    LOG.log("=== Phase 1: Discovery (Resource Graph) ===")
    caches = discover_caches(do_classic, do_enterprise)
    for r in caches:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])

    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        for missing in sorted(wanted - {i.lower() for i in active_ids}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        caches = [c for c in caches if c["subscriptionId"].lower() in wanted]
    elif args.sub:
        key = args.sub.lower()
        caches = [c for c in caches
                  if key in c["sub_name"].lower() or key == c["subscriptionId"].lower()]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for c in caches:
            counts[c["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            caches = [c for c in caches if c["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        caches = [c for c in caches if c["subscriptionId"] in active_ids]

    n_classic = sum(1 for c in caches if c["kind"] == "Classic")
    n_ent     = sum(1 for c in caches if c["kind"] == "Enterprise")
    LOG.log(f"Phase 1 done — {len(caches)} cache(s): {n_classic} classic, {n_ent} enterprise")

    # ── Phase 2: metrics + classification ────────────────────────────────────
    candidates: list[dict] = []
    if caches:
        LOG.log(f"=== Phase 2: GET/SET metrics ({MAX_METRIC_WORKERS} parallel) ===")
        done = [0]; dlock = threading.Lock()

        def scan(cache: dict) -> dict:
            sig = fetch_signals(cache, start_iso, end_iso, now)
            status, reason = classify(sig, now, lookback, unused_for, args.min_history_days)
            with dlock:
                done[0] += 1
                if done[0] % 25 == 0 or done[0] == len(caches):
                    LOG.log(f"  scanned {done[0]}/{len(caches)}")
            return {**cache, "sig": sig, "status": status, "reason": reason}

        with ThreadPoolExecutor(max_workers=MAX_METRIC_WORKERS) as ex:
            scanned = [f.result() for f in as_completed([ex.submit(scan, c) for c in caches])]

        for c in scanned:
            if c["status"] in ("NO_DATA", "METRICS_ERROR", "INSUFFICIENT_HISTORY"):
                excluded.append({"id": c["id"], "name": c["name"], "sub_name": c["sub_name"],
                                 "reason": c["status"], "detail": c["reason"]})
                continue
            if c["status"] == "ACTIVE":
                continue
            c["category"] = c["status"]          # UNUSED | IDLE
            c["idle_days"] = c["sig"]["idle_days"]
            candidates.append(c)
        LOG.log(f"Phase 2 done — {len(candidates)} idle/unused candidate(s)")

    # ── Phase 2b: geo-replication guardrail ──────────────────────────────────
    if candidates:
        LOG.log(f"=== Phase 2b: Geo-replication check ({MAX_GUARD_WORKERS} parallel) ===")
        survivors: list[dict] = []
        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = {ex.submit(geo_guardrail, c): c for c in candidates}
            for fut in as_completed(futs):
                c = futs[fut]
                try:
                    reason, detail = fut.result()
                except Exception as exc:
                    reason, detail = "DR_CHECK_FAILED", f"geo check raised: {str(exc)[:80]}"
                if reason is None:
                    survivors.append(c)
                else:
                    excluded.append({"id": c["id"], "name": c["name"], "sub_name": c["sub_name"],
                                     "reason": reason, "detail": detail})
        candidates = survivors
        LOG.log(f"Phase 2b done — {len(candidates)} after geo exclusion")

    # ── Phase 2c: tag + lock + pub/sub vetoes (downgrade to review, don't drop) ─
    nongetset_bytes = args.nongetset_review_mb * 1024 * 1024
    for c in candidates:
        vetoes, notes = tag_vetoes(c)
        # Pub/sub / streams blind spot: 0 GET/SET but real cache I/O means the cache
        # is NOT safely unused (PUBLISH/SUBSCRIBE, XADD/XREAD never touch GET/SET).
        # Downgrade to review rather than auto-delete.
        bpd = (c.get("sig") or {}).get("io_bytes_per_day", 0.0)
        if bpd >= nongetset_bytes:
            vetoes = list(vetoes) + [
                f"possible non-GET/SET workload (~{bpd / 1048576:.0f} MB/day cache I/O with "
                f"0 GET/SET — pub/sub / streams are invisible to GET/SET); verify before delete"]
        c["vetoes"], c["tag_notes"] = vetoes, notes
    if candidates and not args.no_lock_check:
        LOG.log(f"=== Phase 2c: Lock check ({MAX_GUARD_WORKERS} parallel) ===")

        def add_lock(c: dict) -> None:
            names, _ = get_locks(c["id"])
            if names:
                c["vetoes"] = list(c.get("vetoes", [])) + [f"resource lock ({', '.join(names)})"]

        with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
            futs = [ex.submit(add_lock, c) for c in candidates]
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception:
                    pass

    # ── Phase 3: cost ─────────────────────────────────────────────────────────
    subs_with = sorted({c["subscriptionId"] for c in candidates})
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if subs_with:
        LOG.log(f"=== Phase 3: Cost — {len(subs_with)} sub(s) ===")
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_cost_map(sid, cost_start, cost_end)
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

    for c in candidates:
        c["cost"], c["currency"] = lookup_cost(cost_maps.get(c["subscriptionId"], {}), c["id"])

    # ── Build recommendations ────────────────────────────────────────────────
    recommendations = [to_recommendation(c, days, lookback, unused_for, cost_window) for c in candidates]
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
    by_cat: dict[str, int] = defaultdict(int)
    for c in candidates:
        by_cat[c["category"]] += 1
    excl_counts: dict[str, int] = defaultdict(int)
    for e in excluded:
        excl_counts[e["reason"]] += 1

    metadata = {
        "script":                 SCRIPT_NAME,
        "window":                 m_window,
        "windowDays":             days,
        "lookbackDays":           lookback,
        "unusedForDays":          unused_for,
        "cachesScanned":          len(caches),
        "classicScanned":         n_classic if caches else 0,
        "enterpriseScanned":      n_ent if caches else 0,
        "recommendations":        len(recommendations),
        "estimatedMonthlySaving": round(total_save, 2),
        "currency":               currency,
        "multiCurrency":          multi_currency,
        "savingsByCurrency":      savings_by_currency,
        "byCategory":             dict(by_cat),
        "excludedByGuardrail":    dict(excl_counts),
        "lockCheck":              not args.no_lock_check,
        "strict":                 strict,
        "failedSubscriptions":    failed,
    }
    LOG.log(f"Redis cleaner: {len(recommendations)} recommendation(s), ~{total_save:.2f} {currency}/mo"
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
        description="Emit UNUSED/IDLE Azure Cache for Redis cleanup recommendations as JSON.")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--classic-only", action="store_true", help="Only scan Microsoft.Cache/redis.")
    p.add_argument("--enterprise-only", action="store_true", help="Only scan Microsoft.Cache/redisEnterprise.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--lookback-days", type=int, default=30,
                   help="GET/SET metric window in days (default 30; capped at metric retention 90).")
    p.add_argument("--unused-for-days", type=int, default=None,
                   help="Flag as idle if no GET/SET for at least this many days "
                        "(default: = --lookback-days, i.e. no activity in the whole window).")
    p.add_argument("--min-history-days", type=int, default=MIN_HISTORY_DAYS,
                   help=f"Skip caches with fewer than this many days of metric history "
                        f"(default {MIN_HISTORY_DAYS}; guards against brand-new caches).")
    p.add_argument("--nongetset-review-mb", type=float,
                   default=NONGETSET_REVIEW_BYTES_PER_DAY / 1048576,
                   help="Downgrade a 0-GET/SET cache to review (not delete) if it still moves at "
                        "least this many MB/day of cache I/O — catches pub/sub / streams that are "
                        f"invisible to GET/SET (default {NONGETSET_REVIEW_BYTES_PER_DAY // 1048576}).")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-cache resource-lock lookup (faster, drops a safety veto).")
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

    do_classic    = not args.enterprise_only
    do_enterprise = not args.classic_only
    lookback = max(args.min_history_days, min(args.lookback_days, METRIC_RETENTION_DAYS))
    if lookback != args.lookback_days:
        LOG.log(f"NOTE: lookback clamped to {lookback}d (platform metric retention / min history).")
    unused_for = args.unused_for_days if args.unused_for_days is not None else lookback
    unused_for = max(1, min(unused_for, lookback))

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

    recommendations, metadata = analyze(
        args, do_classic, do_enterprise, lookback, unused_for, args.strict)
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
        out = f"unused_redis_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
