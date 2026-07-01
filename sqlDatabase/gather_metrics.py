#!/usr/bin/env python3
"""
gather_metrics.py

Gathers Azure Monitor usage metrics for the WHOLE SQL workload so we can judge
idle/delete candidates at BOTH layers Azure actually bills:

  * SINGLE databases (Microsoft.Sql/servers/databases, standalone)  -> idle signals
  * ELASTIC POOLS   (Microsoft.Sql/servers/elasticPools)            -> pool utilization
                                                                        + member DB count

WHY BOTH LAYERS
---------------
Azure bills the single DATABASE or the elastic POOL, never the logical server.
Deleting an idle DB inside a pool saves nothing (you still pay for the pool), so
pool-level decisions are made on the POOL, and an EMPTY pool (0 member DBs) is the
clearest waste of all.

INPUT  (produced earlier via Resource Graph):
  singles_inventory.json   list of single DBs   {id,name,server,subscriptionId,resourceGroup,location,skuName,tier,creationDate}
  pools_inventory.json     list of elastic pools {id,name,server,subscriptionId,resourceGroup,location,skuName,tier,capacity}
  pool_dbcounts.json       [{elasticPoolId(lowercased), dbCount}]   member counts

OUTPUT:
  metrics_singles.json     raw idle signals per single DB
  metrics_pools.json       raw utilization per pool (+ dbCount, classification)
  prints a console summary

USAGE:
  AZURE_CONFIG_DIR=~/.eptura python3 gather_metrics.py --days 30
"""

import argparse
import json
import os
import random
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

# ── Knobs ─────────────────────────────────────────────────────────────────────
MAX_WORKERS = 10
MONITOR_RPM = 240
MAX_RETRIES = 5
RETRY_BASE_SEC = 10.0

# Single-DB idle signals. Azure errors the WHOLE call if any requested metric is
# invalid for that resource, and the valid set depends on the purchase model:
#   * dtu_consumption_percent  -> DTU DBs only (Basic/Standard/Premium)
#   * app_cpu_percent          -> serverless vCore only (sku like GP_S_*)
#   * cpu_percent              -> valid for every single DB
# So we request a universal base and add the model-specific ones per DB.
SINGLE_BASE_METRICS = ["cpu_percent", "log_write_percent",
                       "sessions_count", "connection_successful"]

# Pool metrics differ by purchase model: vCore pools expose cpu_percent,
# DTU pools (Basic/Standard/Premium) expose dtu_consumption_percent. Requesting a
# non-existent metric errors the whole call, so we pick per tier.
POOL_METRICS_VCORE = ["cpu_percent", "workers_percent", "sessions_count",
                      "storage_percent", "storage_used"]
POOL_METRICS_DTU = ["dtu_consumption_percent", "workers_percent", "sessions_count",
                    "storage_percent", "storage_used"]

# Idle thresholds (percent of the resource's own limit)
IDLE_PCT = 5.0          # peak utilisation below this == no real work
IDLE_SESSIONS_MAX = 5   # peak concurrent sessions below this == lightly/un-used
DEAD_PCT = 1.0

_AZURE_CONFIG_DIR = os.environ.get("AZURE_CONFIG_DIR")


def _az_env() -> dict[str, str] | None:
    if not _AZURE_CONFIG_DIR:
        return None
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = _AZURE_CONFIG_DIR
    return env


class Log:
    def __init__(self):
        self._lock = threading.Lock()
        self._t0 = time.monotonic()

    def __call__(self, msg):
        with self._lock:
            print(f"[{time.monotonic()-self._t0:7.1f}s] {msg}", flush=True)


LOG = Log()


class TokenBucket:
    def __init__(self, rate_per_sec, burst=None):
        self._rate = rate_per_sec
        self._cap = burst if burst is not None else rate_per_sec
        self._tok = self._cap
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self):
        while True:
            with self._lock:
                now = time.monotonic()
                self._tok = min(self._cap, self._tok + (now - self._last) * self._rate)
                self._last = now
                if self._tok >= 1.0:
                    self._tok -= 1.0
                    return
                wait = (1.0 - self._tok) / self._rate
            time.sleep(wait + random.uniform(0, 0.4))


_monitor = TokenBucket(MONITOR_RPM / 60, burst=20)


def _run_az(args, subscription_id=None):
    cmd = ["az"] + args + ["--output", "json"]
    if subscription_id:
        cmd += ["--subscription", subscription_id]
    r = subprocess.run(cmd, capture_output=True, text=True, env=_az_env())
    if r.returncode != 0 or not r.stdout.strip():
        return None, r.stderr.strip()
    try:
        return json.loads(r.stdout), ""
    except json.JSONDecodeError:
        return None, f"JSON parse error: {r.stdout[:160]}"


def _throttled(stderr):
    s = (stderr or "").lower()
    return "429" in s or "too many requests" in s or "retryable" in s


def az_monitor(args, subscription_id=None):
    _monitor.acquire()
    for attempt in range(MAX_RETRIES):
        res, err = _run_az(args, subscription_id)
        if not _throttled(err):
            return res, err
        wait = RETRY_BASE_SEC * (2 ** attempt) + random.uniform(0, 2)
        LOG(f"  RATE-LIMITED (attempt {attempt+1}/{MAX_RETRIES}), retry in {wait:.0f}s")
        time.sleep(wait)
        _monitor.acquire()
    return None, "gave up after retries"


def _agg(metric_obj, field, how):
    """(value, datapoint_count) for a metric's first timeseries."""
    ts = metric_obj.get("timeseries") or []
    if not ts:
        return 0.0, 0
    data = ts[0].get("data") or []
    vals = [d.get(field) for d in data if d.get(field) is not None]
    if not vals:
        return 0.0, 0
    return (sum(vals) if how == "sum" else max(vals)), len(vals)


def fetch_metrics(resource_id, metrics, start_iso, end_iso, subscription_id):
    res, err = az_monitor(
        ["monitor", "metrics", "list", "--resource", resource_id,
         "--metrics", *metrics, "--start-time", start_iso, "--end-time", end_iso,
         "--interval", "P1D", "--aggregation", "Total", "Maximum"],
        subscription_id=subscription_id,
    )
    if not res or "value" not in res:
        return None, err
    return {m.get("name", {}).get("value"): m for m in res.get("value", [])}, ""


# ── Single DBs ────────────────────────────────────────────────────────────────

def scan_single(db, start_iso, end_iso):
    tier = db.get("tier", "")
    sku = db.get("skuName", "") or ""
    is_dtu = tier in ("Basic", "Standard", "Premium")
    is_serverless = "_S_" in sku
    metrics = list(SINGLE_BASE_METRICS)
    if is_dtu:
        metrics.append("dtu_consumption_percent")
    if is_serverless:
        metrics.append("app_cpu_percent")

    by_name, err = fetch_metrics(db["id"], metrics, start_iso, end_iso, db["subscriptionId"])
    if by_name is None:
        return {**db, "model": "DTU" if is_dtu else "vCore",
                "status": "METRICS_ERROR", "detail": err[:120]}

    def mx(n): return _agg(by_name.get(n, {}), "maximum", "max")
    def tot(n): return _agg(by_name.get(n, {}), "total", "sum")

    cpu, n1 = mx("cpu_percent")
    dtu, n2 = mx("dtu_consumption_percent")   # 0 if not requested
    app, n3 = mx("app_cpu_percent")           # 0 if not requested
    wr, n4 = mx("log_write_percent")
    sess, n5 = mx("sessions_count")
    conn, n6 = tot("connection_successful")
    coverage = max(n1, n2, n3, n4, n5, n6)

    activity = max(cpu, dtu, app)
    rec = {**db, "model": "DTU" if is_dtu else "vCore",
           "activity": round(activity, 2), "writes": round(wr, 2),
           "sessions": int(sess), "conns": int(conn), "coverage": coverage}
    if coverage == 0:
        rec["status"] = "NO_DATA"
    elif sess == 0 and conn == 0 and activity < DEAD_PCT and wr < DEAD_PCT:
        rec["status"] = "DEAD"
    elif activity < IDLE_PCT and wr < 1.0 and sess < IDLE_SESSIONS_MAX:
        rec["status"] = "IDLE"
    else:
        rec["status"] = "ACTIVE"
    return rec


# ── Pools ─────────────────────────────────────────────────────────────────────

def scan_pool(pool, dbcount, start_iso, end_iso):
    is_dtu = pool["tier"] in ("Basic", "Standard", "Premium")
    metrics = POOL_METRICS_DTU if is_dtu else POOL_METRICS_VCORE
    base = {**pool, "dbCount": dbcount, "model": "DTU" if is_dtu else "vCore"}

    if dbcount == 0:
        # Empty pool: still fetch utilisation but it's a delete candidate regardless.
        base["status"] = "EMPTY"

    by_name, err = fetch_metrics(pool["id"], metrics, start_iso, end_iso, pool["subscriptionId"])
    if by_name is None:
        base.setdefault("status", "METRICS_ERROR")
        base["detail"] = err[:120]
        base.update(util=0.0, workers=0.0, sessions=0, storage_pct=0.0, coverage=0)
        return base

    def mx(n): return _agg(by_name.get(n, {}), "maximum", "max")

    util_metric = "dtu_consumption_percent" if is_dtu else "cpu_percent"
    util, n1 = mx(util_metric)
    workers, n2 = mx("workers_percent")
    sess, n3 = mx("sessions_count")
    stor, n4 = mx("storage_percent")
    coverage = max(n1, n2, n3, n4)

    base.update(util=round(util, 2), workers=round(workers, 2),
                sessions=int(sess), storage_pct=round(stor, 2), coverage=coverage)

    if dbcount == 0:
        base["status"] = "EMPTY"
    elif coverage == 0:
        base["status"] = "NO_DATA"
    elif util < IDLE_PCT and workers < IDLE_PCT and sess < IDLE_SESSIONS_MAX:
        base["status"] = "IDLE"
    else:
        base["status"] = "ACTIVE"
    return base


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=30)
    args = p.parse_args()

    if not _AZURE_CONFIG_DIR:
        LOG("WARNING: AZURE_CONFIG_DIR not set — using default az session")

    singles = json.load(open("singles_inventory.json"))
    pools = json.load(open("pools_inventory.json"))
    dbcounts = {r["elasticPoolId"]: r["dbCount"] for r in json.load(open("pool_dbcounts.json"))}

    now = datetime.now(timezone.utc)
    start = now - timedelta(days=args.days)
    start_iso, end_iso = start.strftime("%Y-%m-%dT%H:%M:%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ")
    LOG(f"Window: {start.date()} -> {now.date()} ({args.days}d)  "
        f"| {len(singles)} single DBs, {len(pools)} pools")

    # Single DBs
    LOG(f"\n=== Single databases ({len(singles)}) ===")
    single_results = []
    done = 0
    lock = threading.Lock()
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(scan_single, d, start_iso, end_iso) for d in singles]
        for f in as_completed(futs):
            single_results.append(f.result())
            with lock:
                done += 1
                if done % 50 == 0 or done == len(singles):
                    LOG(f"  scanned {done}/{len(singles)}")
    json.dump(single_results, open("metrics_singles.json", "w"), indent=2)

    # Pools
    LOG(f"\n=== Elastic pools ({len(pools)}) ===")
    pool_results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(scan_pool, p, dbcounts.get(p["id"].lower(), 0), start_iso, end_iso)
                for p in pools]
        for f in as_completed(futs):
            pool_results.append(f.result())
    LOG(f"  scanned {len(pool_results)}/{len(pools)}")
    json.dump(pool_results, open("metrics_pools.json", "w"), indent=2)

    # ── Summary ───────────────────────────────────────────────────────────────
    def counts(rows, key="status"):
        c = {}
        for r in rows:
            c[r[key]] = c.get(r[key], 0) + 1
        return c

    LOG("\n" + "=" * 72)
    LOG("SINGLE DATABASES")
    for k, v in sorted(counts(single_results).items()):
        LOG(f"  {k:<14} {v}")

    LOG("\nELASTIC POOLS")
    for k, v in sorted(counts(pool_results).items()):
        LOG(f"  {k:<14} {v}")

    # Highlight the delete/downsize surface the single-DB script misses
    empty = [p for p in pool_results if p["status"] == "EMPTY"]
    idle_pools = [p for p in pool_results if p["status"] == "IDLE"]
    LOG("\n" + "-" * 72)
    LOG(f"EMPTY pools (0 DBs, pure waste): {len(empty)}")
    for p in sorted(empty, key=lambda x: -x.get("capacity", 0)):
        LOG(f"   {p['name'][:34]:<34} {p['skuName']:<13} cap={p.get('capacity')}  {p['sub_name'] if 'sub_name' in p else p['subscriptionId'][:8]}")
    LOG(f"\nIDLE pools (have DBs, ~no utilisation): {len(idle_pools)}")
    for p in sorted(idle_pools, key=lambda x: -x.get("capacity", 0)):
        LOG(f"   {p['name'][:34]:<34} {p['skuName']:<13} cap={p.get('capacity')} "
            f"util={p['util']}% workers={p['workers']}% sess={p['sessions']} dbs={p['dbCount']}")

    dead_idle = [d for d in single_results if d["status"] in ("DEAD", "IDLE")]
    LOG(f"\nIDLE/DEAD single DBs: {len(dead_idle)}")

    LOG("\nSaved: metrics_singles.json, metrics_pools.json")


if __name__ == "__main__":
    main()
