#!/usr/bin/env python3
"""
cleaner_json.py

JSON variant of cleaner.py. Finds App Service Plans that are wasting money across
an Azure tenant (EMPTY or FULLY_IDLE) and emits a single recommendation CATEGORY in
the shared FinOps JSON shape — one recommendation per resource.

This file is the JSON copy described in APPSERVICE_JSON_WRAPPER_REQUIREMENTS.md.
The original cleaner.py (Excel output) is left untouched. This copy:
  * produces JSON only (no Excel),
  * uses a rolling LAST-30-DAYS cost window from the run date (default, via --days),
  * supports --category-json-output for the wrapper (appservice_recommendations.py),
  * tracks per-subscription failures in the category metadata (lenient by default;
    use --strict to abort the whole run if any subscription fails).

CATEGORY
--------
  factorKey = "cleaner_appservice_compute"

PLAN CATEGORIES (per resource)
------------------------------
  EMPTY       – numberOfSites == 0 AND no web/function app maps to the plan. (HIGH)
  FULLY_IDLE  – has apps, every app is Stopped, fully accounted, and no deployment
                slot is still running.                                       (MEDIUM)

SCOPE (plan-level billing boundary vs the Azure Functions engine)
-----------------------------------------------------------------
We recommend on plans that bill FLAT at the plan level: every dedicated tier
(Basic/Standard/Premium/PremiumV3/Isolated) — INCLUDING a dedicated plan that hosts
function apps, because deleting the plan is what stops the charge. We defer the
auto-scaling function plan tiers (Consumption/Dynamic, Elastic Premium, Flex) to the
Azure Functions engine (idle_functions.py / overprovisioned_functions.py); those do
not bill flat at the plan level and it owns their lifecycle. The routing keys on the
plan TIER, not kind — a dedicated plan can carry kind="functionapp" yet is still ours.

DELETE SAFETY (why the extra inventory calls)
---------------------------------------------
Both categories emit an IRREVERSIBLE delete, so neither trusts numberOfSites alone —
that counter can be stale and does not distinguish a running deployment slot. Every
plan is cross-checked against the real sites on it (az webapp list + az functionapp
list), and a FULLY_IDLE candidate's apps have their slots enumerated before deletion.
A plan whose emptiness/idleness cannot be positively verified is NOT recommended.

USAGE
-----
  az login                                       # or AZURE_CONFIG_DIR=~/.eptura az login
  python3 cleaner_json.py                          # full tenant -> envelope JSON
  python3 cleaner_json.py --test                   # single (richest) subscription
  python3 cleaner_json.py --sub "Prod"             # one named subscription
  python3 cleaner_json.py --output cleaner.json    # full envelope (single category)
  python3 cleaner_json.py --category-json-output c.json   # category object only (wrapper)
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
FACTOR_KEY = "cleaner_appservice_compute"
SCRIPT_NAME = "cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_SUB_WORKERS  = 8    # parallel subscription discovery (ARM reads)
MAX_COST_WORKERS = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM    = 20   # 20 calls/min across whole tenant (Azure hard limit)
CM_SUB_RPM       = 4    # 4 calls/min per subscription (Azure hard limit)
MAX_RETRIES      = 6
RETRY_BASE_SEC   = 15.0

# Tiers that never carry a fixed charge — matched case-insensitively.
FREE_TIER_TOKENS = {"free", "shared", "dynamic"}      # Dynamic = Functions Consumption
FREE_SKU_NAMES   = {"f1", "d1", "y1"}                 # F1/D1 shared, Y1 consumption
# ─────────────────────────────────────────────────────────────────────────────

# Per-client az session isolation. Set once at startup before threads spawn.
_AZURE_CONFIG_DIR: str | None = None


def _az_env() -> dict[str, str] | None:
    """Build the environment for az subprocesses, injecting AZURE_CONFIG_DIR if set."""
    if not _AZURE_CONFIG_DIR:
        return None
    env = os.environ.copy()
    env["AZURE_CONFIG_DIR"] = _AZURE_CONFIG_DIR
    return env


class ProgressLogger:
    """Thread-safe stderr progress logger (keeps stdout clean for JSON if needed)."""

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


def az(args: list[str], subscription_id: str | None = None, is_cm: bool = False) -> Any:
    """Run az with backoff retry on throttling. is_cm=True honours CM rate limiters."""
    if is_cm:
        _cm_global_limiter.acquire()
        if subscription_id:
            _sub_cm_limiter(subscription_id).acquire()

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

    LOG.log(f"  ERROR: gave up after {MAX_RETRIES} retries — {args[:3]}")
    return None


# ── Auth / session ────────────────────────────────────────────────────────────

def ensure_logged_in() -> dict:
    """Confirm an az session exists. Returns the active account, or exits non-zero."""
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


# Subscription states that still run/bill resources ("Disabled" stops new billing).
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}


def get_subscriptions(include_disabled: bool = False) -> list[dict]:
    result = az(["account", "list", "--all"]) or []
    if include_disabled:
        return result
    return [s for s in result if s.get("state") in ACTIVE_SUB_STATES]


# ── SKU helpers ───────────────────────────────────────────────────────────────

def sku_label(sku: dict) -> str:
    tier = sku.get("tier") or sku.get("name") or "Unknown"
    size = sku.get("size") or sku.get("name") or ""
    return f"{tier} ({size})" if size and size not in tier else tier


def is_free_tier(sku: dict) -> bool:
    tier = (sku.get("tier") or "").lower()
    name = (sku.get("name") or "").lower()
    if any(tok in tier for tok in FREE_TIER_TOKENS):
        return True
    return name in FREE_SKU_NAMES


def is_function_plan(plan: dict) -> bool:
    kind = (plan.get("kind") or "").lower()
    tier = ((plan.get("sku") or {}).get("tier") or "").lower()
    return "functionapp" in kind or "elastic" in kind or tier in ("dynamic", "elasticpremium")


# Auto-scaling function plan TIERS owned by the Azure Functions engine
# (idle_functions.py / overprovisioned_functions.py): Consumption (Dynamic),
# Elastic Premium, Flex Consumption. These do NOT bill flat at the plan level, so
# their lifecycle is the Functions engine's call. We key on TIER, not kind — a
# DEDICATED plan (Basic/Standard/Premium/Isolated) that happens to host a function
# app can carry kind="functionapp" but still bills at the plan level, so it stays
# ours. Cross-checking those apps is exactly why we inventory function apps.
AUTOSCALE_FUNCTION_TIERS = {"dynamic", "elasticpremium", "flexconsumption"}


def is_autoscale_function_plan(plan: dict) -> bool:
    tier = ((plan.get("sku") or {}).get("tier") or "").lower()
    return tier in AUTOSCALE_FUNCTION_TIERS


# ── Plan listing ──────────────────────────────────────────────────────────────

def list_plans(sub_id: str) -> list[dict]:
    """List App Service Plans in a subscription, deduplicated by resource ID."""
    plans = az(["appservice", "plan", "list"], subscription_id=sub_id) or []
    seen: set[str] = set()
    unique: list[dict] = []
    for p in plans:
        pid = (p.get("id") or "").lower()
        if pid and pid not in seen:
            seen.add(pid)
            unique.append(p)
    return unique


def list_apps_on_plan(sub_id: str) -> tuple[dict[str, list[dict]], bool]:
    """Map plan_id -> [sites] across BOTH web apps and function apps, deduped by id.

    `az webapp list` returns web apps only; function apps need `az functionapp list`.
    Both are inventoried so EMPTY / FULLY_IDLE can be verified against the real sites
    on a plan rather than the plan's `numberOfSites` counter alone (which can be stale
    and does not distinguish a running deployment slot).

    Returns (by_plan, inventory_ok). inventory_ok is False if either list call FAILED
    (returned None after retries) — as opposed to legitimately returning no apps — so
    the caller can refuse to emit a delete it could not verify.
    """
    by_plan: dict[str, list[dict]] = defaultdict(list)
    seen: set[str] = set()
    inventory_ok = True
    for base in ("webapp", "functionapp"):
        apps = az([base, "list"], subscription_id=sub_id)
        if apps is None:                 # call failed (not the same as "no apps")
            inventory_ok = False
            apps = []
        for a in apps:
            aid = (a.get("id") or "").lower()
            if not aid or aid in seen:
                continue
            seen.add(aid)
            plan_id = (a.get("serverFarmId") or a.get("appServicePlanId") or "").lower()
            if plan_id:
                a["_slot_base"] = base    # which CLI to use for its slot list
                by_plan[plan_id].append(a)
    return dict(by_plan), inventory_ok


def _app_has_active_slot(app: dict, sub_id: str) -> bool | None:
    """True if the app has a non-stopped deployment slot, False if it has none / all
    stopped, or None if the slots could NOT be enumerated (caller treats None as
    unsafe). Deployment slots serve traffic and bill independently of their parent
    app's power state, so a stopped production app can still front a running slot."""
    name = app.get("name")
    rg = app.get("resourceGroup")
    if not name or not rg:
        return None
    base = app.get("_slot_base") or "webapp"
    slots = az([base, "deployment", "slot", "list", "--name", name, "--resource-group", rg],
               subscription_id=sub_id)
    if slots is None:                     # call failed → cannot confirm
        return None
    for s in slots:                       # [] (no slots) falls straight through to False
        if (s.get("state") or "").lower() not in ("stopped", "disabled"):
            return True
    return False


def _slots_block_delete(apps: list[dict], sub_id: str) -> bool:
    """True if ANY app has a running slot OR its slots cannot be verified (fail-safe:
    uncertainty must block a FULLY_IDLE delete recommendation)."""
    for a in apps:
        res = _app_has_active_slot(a, sub_id)
        if res is None or res:
            return True
    return False


# ── Cost Management ───────────────────────────────────────────────────────────

def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for the window."""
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
                    "values": ["Microsoft.Web/serverFarms", "microsoft.web/serverfarms"],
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


# ── Phase 1: discovery + classification ──────────────────────────────────────

def discover_subscription(sub: dict, include_stopped: bool) -> dict:
    """List plans for a sub and classify each as EMPTY / FULLY_IDLE candidate."""
    sub_id, sub_name = sub["id"], sub["name"]
    LOG.log(f"[{sub_name}] listing plans …")
    plans = list_plans(sub_id)

    # Always inventory the real sites on each plan (cheap: 2 ARM list calls per sub).
    # EMPTY and FULLY_IDLE both recommend an IRREVERSIBLE delete, so neither may rest
    # on the plan's numberOfSites counter alone — it can be stale and it hides slots.
    apps_by_plan, inventory_ok = list_apps_on_plan(sub_id)

    candidates: list[dict] = []
    empty_total = 0
    skipped_stale = 0        # numberOfSites=0 contradicted by a live site
    skipped_unverified = 0   # could not confirm because the inventory call failed
    skipped_slot = 0         # all apps stopped but a slot is active/unverifiable
    skipped_funcplan = 0     # Consumption/EP/Flex — owned by the Functions engine

    for plan in plans:
        sku   = plan.get("sku") or {}
        n     = plan.get("numberOfSites", 0) or 0
        tier  = (sku.get("tier") or "Unknown")
        apps  = apps_by_plan.get((plan.get("id") or "").lower(), [])

        # Consumption / Elastic Premium / Flex plans do not bill flat at the plan
        # level — the Azure Functions engine owns their lifecycle. Dedicated plans
        # that host function apps DO bill at the plan level and stay in scope here.
        if is_autoscale_function_plan(plan):
            skipped_funcplan += 1
            continue

        category = None
        running = stopped = 0

        if n == 0:
            # CRITICAL #2 fix: don't trust numberOfSites==0 blindly.
            if apps:
                # Counter says empty but real sites map to the plan → stale. Never delete.
                skipped_stale += 1
                LOG.log(f"  SKIP [{plan.get('name')}] numberOfSites=0 but {len(apps)} "
                        f"live site(s) map to it — stale counter, not EMPTY")
            elif not inventory_ok:
                # Counter says empty but we could not inventory sites → cannot confirm.
                skipped_unverified += 1
                LOG.log(f"  SKIP [{plan.get('name')}] numberOfSites=0 but site inventory "
                        f"unavailable — cannot confirm EMPTY")
            else:
                category = "EMPTY"
                empty_total += 1
        elif include_stopped and inventory_ok and apps:
            stopped = sum(1 for a in apps if (a.get("state") or "").lower() in ("stopped", "disabled"))
            running = len(apps) - stopped
            # Every top-level site must be accounted for (guards hidden function apps).
            fully_accounted = (len(apps) == n)
            if running == 0 and stopped > 0 and fully_accounted:
                # CRITICAL #1 fix: a stopped app can still front a RUNNING slot, which
                # numberOfSites may not count. Confirm no slot is live before deleting.
                if _slots_block_delete(apps, sub_id):
                    skipped_slot += 1
                    LOG.log(f"  SKIP [{plan.get('name')}] all apps stopped but a slot is "
                            f"active/unverifiable — not FULLY_IDLE")
                else:
                    category = "FULLY_IDLE"

        if category is None:
            continue  # active / partial — not wasted

        candidates.append({
            "sub_id":           sub_id,
            "sub_name":         sub_name,
            "resource_group":   plan.get("resourceGroup") or "",
            "plan_name":        plan.get("name") or "",
            "location":         plan.get("location") or "",
            "sku":              sku_label(sku),
            "sku_tier":         tier,
            "is_free":          is_free_tier(sku),
            "is_function":      is_function_plan(plan),
            "category":         category,
            "num_sites":        n,
            "running_apps":     running,
            "stopped_apps":     stopped,
            "plan_resource_id": plan.get("id") or "",
            "cost":             0.0,
            "currency":         "N/A",
        })

    skips = skipped_stale + skipped_unverified + skipped_slot
    LOG.log(f"[{sub_name}] {len(plans)} plan(s), {empty_total} empty, {len(candidates)} candidate(s)"
            + (f", {skipped_funcplan} function-plan(s) deferred to Functions engine" if skipped_funcplan else "")
            + (f", {skips} guarded skip(s) "
               f"(stale={skipped_stale}, unverified={skipped_unverified}, slot={skipped_slot})"
               if skips else ""))
    return {"sub_id": sub_id, "sub_name": sub_name,
            "total_plans": len(plans), "candidates": candidates,
            "skippedFunctionPlan": skipped_funcplan,
            "skippedStaleCounter": skipped_stale,
            "skippedUnverified": skipped_unverified,
            "skippedActiveSlot": skipped_slot}


# ── Window ────────────────────────────────────────────────────────────────────

def last_n_days(now: datetime, days: int) -> tuple[str, str, str]:
    """(cm_start_date, cm_end_date, human_label) for a rolling window ending now."""
    start = now - timedelta(days=days)
    return (start.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"),
            f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})")


# ── Recommendation mapping ────────────────────────────────────────────────────

def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def _arm_region(region: str) -> str:
    """Azure display name -> ARM region code: 'UK South' -> 'uksouth'."""
    return "".join((region or "").split()).lower()


def to_recommendation(c: dict, days: int) -> dict:
    """Map one EMPTY/FULLY_IDLE candidate to the shared recommendation shape."""
    cost = c.get("cost") or 0.0
    monthly = round(cost * 30.0 / days, 2)          # window cost normalised to 30 days
    cur = _currency(c)
    category = c["category"]

    if category == "EMPTY":
        action = "delete_app_service_plan"
        confidence = "HIGH"
        reason = "has no apps attached (numberOfSites=0)"
        classification = "Plan has zero apps attached"
    else:  # FULLY_IDLE
        action = "delete_stopped_apps_and_app_service_plan"
        confidence = "MEDIUM"
        reason = f"has {c['stopped_apps']} app(s), all stopped"
        classification = "All visible apps are stopped and fully accounted for"

    if monthly > 0:
        money = f" It billed {monthly:.2f} {cur} over the last {days} days; deleting it stops the charge."
    else:
        money = " It carries no fixed charge (free/shared tier); deleting it removes clutter."

    description = (f"Delete {category} App Service Plan '{c['plan_name']}' ({c['sku']}) — "
                   f"it {reason}.{money}")

    return {
        "subscriptionId":   c["sub_id"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["plan_resource_id"],
        "resourceName":     c["plan_name"],
        "region":           _arm_region(c["location"]),
        "action":           action,
        "currentConfig": {
            "category":     category,
            "sku":          c["sku"],
            "skuTier":      c["sku_tier"],
            "appCount":     c["num_sites"],
            "runningApps":  c["running_apps"],
            "stoppedApps":  c["stopped_apps"],
        },
        "recommendedConfig": {
            "targetState":      "removed",
            "deleteResourceIds": [c["plan_resource_id"]],
            "requiresReview":   True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      description,
        "metadata": {
            "script":               SCRIPT_NAME,
            "category":             category,
            "costWindowDays":       days,
            "costWindowSavings":    round(cost, 2),
            "annualizedSavings":    round(cost * 365.0 / days, 2),
            "isFreeTier":           c["is_free"],
            "isFunctionPlan":       c["is_function"],
            "resourceGroup":        c["resource_group"],
            "classificationReason": classification,
            "confidence":           confidence,
        },
    }


# ── Analysis (returns recommendations + category metadata) ─────────────────────

def analyze(subs: list[dict], days: int, include_stopped: bool, strict: bool) -> tuple[list[dict], dict]:
    now = datetime.now(timezone.utc)
    start_date, end_date, period_label = last_n_days(now, days)
    LOG.log(f"Cost window: {start_date} -> {end_date} ({days} days)")

    failed: list[dict] = []

    # ── Phase 1: discovery + classification ──────────────────────────────────
    LOG.log(f"=== Phase 1: Discovery ({min(MAX_SUB_WORKERS, len(subs))} parallel) ===")
    sub_summaries: list[dict] = []
    candidates: list[dict] = []
    with ThreadPoolExecutor(max_workers=min(MAX_SUB_WORKERS, len(subs))) as ex:
        futs = {ex.submit(discover_subscription, s, include_stopped): s for s in subs}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                res = fut.result()
                sub_summaries.append(res)
                candidates.extend(res["candidates"])
            except Exception as exc:
                LOG.log(f"  ERROR [{s['name']}]: {exc}")
                failed.append({"subscriptionId": s["id"], "subscriptionName": s["name"],
                               "phase": "discovery", "error": str(exc)[:200]})
                if strict:
                    raise
    LOG.log(f"Phase 1 done — {len(candidates)} candidate plan(s) across {len(sub_summaries)} sub(s)")

    # ── Phase 2: cost fetch — ONE grouped CM call per subscription ───────────
    subs_with_candidates = sorted({c["sub_id"] for c in candidates})
    if subs_with_candidates:
        LOG.log(f"=== Phase 2: Cost fetch — {len(subs_with_candidates)} sub(s) ===")
        sub_name_by_id = {c["sub_id"]: c["sub_name"] for c in candidates}
        cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
        lock = threading.Lock()

        def fetch_map(sub_id: str) -> None:
            cmap = get_sub_cost_map(sub_id, start_date, end_date)
            with lock:
                cost_maps[sub_id] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sub_id,'')[:30]}] priced {len(cmap)} plan(s)")

        with ThreadPoolExecutor(max_workers=MAX_COST_WORKERS) as ex:
            futs2 = {ex.submit(fetch_map, sid): sid for sid in subs_with_candidates}
            for fut in as_completed(futs2):
                sid = futs2[fut]
                try:
                    fut.result()
                except Exception as exc:
                    LOG.log(f"  ERROR cost map {sid[:8]}: {exc}")
                    failed.append({"subscriptionId": sid, "phase": "cost", "error": str(exc)[:200]})
                    if strict:
                        raise

        for c in candidates:
            cmap = cost_maps.get(c["sub_id"], {})
            cost, currency = cmap.get(c["plan_resource_id"].lower(), (0.0, "N/A"))
            c["cost"], c["currency"] = cost, currency

    paid = [c for c in candidates if (c.get("cost") or 0.0) > 0]
    free = [c for c in candidates if (c.get("cost") or 0.0) <= 0]
    currency = next((c["currency"] for c in paid if c["currency"] not in ("N/A", "")), "USD")

    recommendations = [to_recommendation(c, days) for c in candidates]
    recommendations.sort(key=lambda r: -(r["potentialSavings"] or 0.0))

    metadata = {
        "script":               SCRIPT_NAME,
        "window":               period_label,
        "windowDays":           days,
        "subscriptionsScanned": len(sub_summaries),
        "candidatesFound":      len(candidates),
        "paidCandidates":       len(paid),
        "freeCandidates":       len(free),
        "currency":             currency,
        # Consumption/Elastic-Premium/Flex plans intentionally left to the Azure
        # Functions engine (they don't bill flat at the plan level). Dedicated plans
        # hosting function apps are kept — they bill at the plan level.
        "functionPlansDeferred": sum(s.get("skippedFunctionPlan", 0) for s in sub_summaries),
        # Deletes that were suppressed by the site-inventory / slot guards. Non-zero
        # here means a plan LOOKED empty/idle by numberOfSites but was not verifiably
        # safe to delete — surfaced so a reviewer can see the guard actually fired.
        "guardedSkips": {
            "staleCounter":  sum(s.get("skippedStaleCounter", 0) for s in sub_summaries),
            "unverified":    sum(s.get("skippedUnverified", 0) for s in sub_summaries),
            "activeSlot":    sum(s.get("skippedActiveSlot", 0) for s in sub_summaries),
        },
        "strict":               strict,
        "failedSubscriptions":  failed,
    }
    LOG.log(f"Cleaner: {len(recommendations)} recommendation(s) ({len(paid)} paid, {len(free)} free)")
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
    p = argparse.ArgumentParser(description="Emit cleaner (empty/idle App Service Plan) recommendations as JSON.")
    p.add_argument("--test", action="store_true",
                   help="Run end-to-end on a SINGLE (richest) subscription.")
    p.add_argument("--sub", default=None,
                   help="Target one subscription by name or ID (implies single-sub run).")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--empty-only", action="store_true",
                   help="Only report EMPTY plans (zero apps). Default also finds FULLY_IDLE.")
    p.add_argument("--days", type=int, default=30, help="Cost window in days (default 30).")
    p.add_argument("--include-disabled-subs", action="store_true",
                   help="Also scan subscriptions not in an active state (Enabled/Warned/PastDue).")
    p.add_argument("--config-dir", default=None, metavar="PATH",
                   help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    p.add_argument("--output", default=None,
                   help="Full envelope JSON path (single category). Auto-named if omitted "
                        "and --category-json-output is not given.")
    p.add_argument("--category-json-output", default=None, metavar="PATH",
                   help="Write ONLY the category object to PATH (used by the wrapper).")
    p.add_argument("--strict", action="store_true",
                   help="Abort (non-zero exit) if any subscription fails. Default: log in metadata.")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    return p.parse_args()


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


def select_subscriptions(args, subs: list[dict]) -> list[dict]:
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
        LOG.log("TEST MODE: probing plan counts to pick the richest subscription …")
        counts: list[tuple[int, dict]] = []
        with ThreadPoolExecutor(max_workers=MAX_SUB_WORKERS) as ex:
            futs = {ex.submit(lambda s: len(list_plans(s["id"])), s): s for s in subs}
            for fut in as_completed(futs):
                counts.append((fut.result(), futs[fut]))
        counts.sort(key=lambda x: -x[0])
        chosen = counts[0][1]
        LOG.log(f"TEST MODE: selected '{chosen['name']}' ({counts[0][0]} plans)")
        return [chosen]
    return subs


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
        LOG.log("Using default Azure CLI session (no --config-dir given).")

    account = ensure_logged_in()
    LOG.log(f"Active account: {account.get('name','?')}  tenant={account.get('tenantId','?')}")

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    if not subs:
        print("ERROR: no subscriptions found.", file=sys.stderr)
        sys.exit(1)
    LOG.log(f"Found {len(subs)} subscription(s).")
    subs = select_subscriptions(args, subs)

    recommendations, metadata = analyze(subs, args.days, not args.empty_only, args.strict)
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
        out = f"cleaner_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
