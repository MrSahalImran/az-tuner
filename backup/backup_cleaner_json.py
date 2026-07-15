#!/usr/bin/env python3
"""
backup_cleaner_json.py

Surfaces WASTED Azure Backup protected items across a tenant and emits a single
recommendation CATEGORY in the shared FinOps JSON shape — one recommendation per
backup item. Azure Backup sibling of the snapshot / redis / LB cleaners, same
output contract as snapshot_cleaner_json.py.

WHAT "WASTE" MEANS FOR AZURE BACKUP
-----------------------------------
Azure Backup bills two ways: a per-item PROTECTED-INSTANCE fee (while protection is
active) and BACKUP STORAGE for the retained recovery points. A backup item keeps
costing money after it has stopped doing useful work in two classic ways:

  * ProtectionStopped / BackupsSuspended (retain data) — backups are no longer
    being taken, but the retained recovery points keep billing vault storage
    indefinitely until someone deletes the backup data. (The "stop backup with
    retain data" trap — the backup analogue of a stopped-but-billing resource.)
  * Source datasource deleted — the protected VM / storage account / DB is gone,
    yet the backup item lingers. If protection is still active it also bleeds a
    protected-instance fee for a resource that no longer exists.

SAFETY STANCE (aligned with snapshot_cleaner_json.py)
-----------------------------------------------------
Deleting backup data is IRREVERSIBLE and a backup is, by definition, a last-resort
copy — so only the CLEANEST case is emitted as a delete, and every riskier sub-case
is carved out to review instead:

  STOPPED_SOURCE_LIVE     ProtectionStopped, source resource still exists — a frozen
                          historical tail of a still-living resource. Emitted as delete
                          ONLY when the source is verified at RESOURCE granularity and
                          the vault has no immutability / MUA block.
                                                    -> delete_backup_data (MEDIUM)
  ORPHANED_SOURCE_DELETED source datasource gone — retained data may be the ONLY
                          surviving copy (and still bleeds a protected-instance fee
                          if active)                -> review_backup_item (LOW)
  BACKUPS_SUSPENDED       BackupsSuspended with a live source — suspension is sometimes
                          a deliberate security posture, so never auto-delete.
                                                    -> review_backup_item (LOW)
  PROTECTION_ERROR        ProtectionError with an unverifiable source — possibly an
                          abandoned/failed backup.  -> review_backup_item (LOW)
  STOPPED_UNVERIFIED      stopped but source could not be verified (on-prem/DPM item,
                          an Azure Files share behind a live storage account, or an
                          incomplete inventory this run)
                                                    -> review_backup_item (LOW)
  KEEP_VETO               a resource lock (any scope), protective tag, or a vault
                          immutability / MUA delete-block
                                                    -> review_backup_item (LOW)
  EMPTY_VAULT             (opt-in, --include-empty-vaults) a Recovery Services vault
                          with no backup items, registered containers, or ASR
                          replication items — clutter, ~0 cost. (Microsoft.DataProtection
                          backup vaults are out of scope.)
                                                    -> delete_recovery_services_vault

CATEGORY
--------
  factorKey = "cleaner_backup_storage"

RESOURCE TYPES COVERED
----------------------
  microsoft.recoveryservices/vaults/backupfabrics/protectioncontainers/protecteditems
  microsoft.recoveryservices/vaults        (empty vaults, only with --include-empty-vaults)

GUARDRAILS (excluded, never emitted) — surfaced as counts in category metadata:
  HEALTHY_PROTECTED   protectionState=Protected AND source exists (a working backup)
  TOO_RECENT          last recovery point younger than --min-age-days (still in use)
  TRANSIENT_STATE     IRPending / initial replication — not settled yet
  SOFT_DELETED        already scheduled for deferred (soft) delete — Azure is
                      cleaning it up already
  PROTECTION_ERROR_LIVE  ProtectionError but the source still exists — usually a
                      fixable backup failure, not cleanup waste
  OTHER_STATE         any other protection state we do not classify as waste

FAIL-CLOSED SOURCE VERIFICATION
-------------------------------
"Source deleted" rests on isDatasourceDeleted (authoritative when true) and, for
Azure-native items, a cross-check of sourceResourceId against the live-resource set
paged from Resource Graph. If that set is INCOMPLETE (throttled), absence can no
longer be trusted, so a stopped item is downgraded to STOPPED_UNVERIFIED rather than
risk a false "orphaned" delete. --strict aborts the whole run instead.

COST NOTE (per-vault, attributed)
---------------------------------
Azure Backup cost is billed at the VAULT resource, not per backup item — Cost
Management has no per-item dimension. We take each vault's billed cost and attribute
an EQUAL SHARE across the vault's protected items (costBasis="vault_share"). This is
a directional average, not an exact per-item figure — the full vaultMonthlyCost and
vaultProtectedItemCount are exposed in metadata so the attribution is auditable.
Stopped items (storage only, no instance fee) are cheaper than active ones, so the
equal share slightly OVER-states them; treat potentialSavings as an upper hint.

USAGE
-----
  AZURE_CONFIG_DIR=~/.itron az login
  python3 backup_cleaner_json.py --config-dir ~/.itron              # envelope JSON
  python3 backup_cleaner_json.py --test
  python3 backup_cleaner_json.py --category-json-output backup.json  # category only (wrapper)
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

# ── Category identity ─────────────────────────────────────────────────────────
FACTOR_KEY = "cleaner_backup_storage"
SCRIPT_NAME = "backup_cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_GUARD_WORKERS = 8    # parallel resource-lock lookups
MAX_COST_WORKERS  = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM  = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM     = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MAX_RETRIES    = 6
RETRY_BASE_SEC = 15.0

# ── Staleness knob ────────────────────────────────────────────────────────────
DEFAULT_MIN_AGE_DAYS = 30   # never surface a stopped item whose last recovery point
                            # is younger than this (avoids catching fresh migrations)

# Protection states that mean "no longer backing up, data retained" -> waste.
STOPPED_STATES = {"protectionstopped", "backupssuspended"}
# ProtectionError: source is often deleted/broken, but on a LIVE source it is usually
# a fixable backup failure rather than cleanup waste -> handled cautiously (review only).
ERROR_STATES = {"protectionerror"}
# States that are transient / not-yet-settled -> exclude.
TRANSIENT_STATES = {"irpending", "registering"}
# Azure-native management types whose sourceResourceId is an Azure resource we can
# verify. Anything else (MAB / DPM / AzureBackupServer) is on-prem -> unverifiable.
AZURE_NATIVE_MGMT = {"azureiaasvm", "azureworkload", "azurestorage"}
# Vault immutability states that block/gate backup-data deletion while active.
IMMUTABILITY_BLOCKERS = {"locked", "unlocked"}

# Tags that mean "leave it alone" (hard veto) and "managed by code" (hard veto).
PROTECT_TAG_TOKENS = {
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover", "golden", "baseline", "compliance",
    "legalhold", "legal-hold", "retention",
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
    """Run az with backoff retry on throttling. Honours the Cost Management limiter."""
    def _throttle_gate():
        if is_cm:
            _cm_global_limiter.acquire()
            if subscription_id:
                _sub_cm_limiter(subscription_id).acquire()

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

# Backup protected items live in the recoveryservicesresources table (NOT resources).
ITEM_QUERY = """
recoveryservicesresources
| where type =~ 'microsoft.recoveryservices/vaults/backupfabrics/protectioncontainers/protecteditems'
| extend p = parse_json(properties)
| project id, name, subscriptionId, resourceGroup, location, tags,
          friendlyName             = tostring(p.friendlyName),
          protectionState          = tostring(p.protectionState),
          protectionStatus         = tostring(p.protectionStatus),
          lastBackupStatus         = tostring(p.lastBackupStatus),
          lastBackupTime           = tostring(p.lastBackupTime),
          lastRecoveryPoint        = tostring(p.lastRecoveryPoint),
          sourceResourceId         = tostring(p.sourceResourceId),
          policyName               = tostring(p.policyName),
          backupManagementType     = tostring(p.backupManagementType),
          workloadType             = tostring(p.workloadType),
          vaultId                  = tostring(p.vaultId),
          isArchiveEnabled         = tobool(p.isArchiveEnabled),
          isDatasourceDeleted      = tostring(p.isDatasourceDeleted),
          isScheduledForDeferredDelete = tostring(p.isScheduledForDeferredDelete)
"""

# Recovery Services vaults + their security settings (immutability / MUA gate a
# backup-data delete; reused by --include-empty-vaults).
VAULT_QUERY = """
resources
| where type =~ 'microsoft.recoveryservices/vaults'
| extend s = parse_json(properties).securitySettings
| project id, name, subscriptionId, resourceGroup, location, tags,
          sku          = tostring(sku.name),
          immutability = tostring(s.immutabilitySettings.state),
          mua          = tostring(s.multiUserAuthorization),
          softDelete   = tostring(s.softDeleteSettings.softDeleteState)
"""

# Vault-scoped children that BLOCK a vault delete even with zero backup items:
# registered protection containers, and ASR replication items/migration items. (Backup
# jobs / alerts / default policies do NOT block deletion, so they are excluded here.)
VAULT_BLOCKER_QUERY = """
recoveryservicesresources
| where type in~ (
    'microsoft.recoveryservices/vaults/backupfabrics/protectioncontainers',
    'microsoft.recoveryservices/vaults/replicationfabrics/replicationprotectioncontainers/replicationprotecteditems',
    'microsoft.recoveryservices/vaults/replicationfabrics/replicationprotectioncontainers/replicationmigrationitems',
    'microsoft.recoveryservices/vaults/replicationfabrics/replicationprotectioncontainers/replicationprotectableitems'
  )
| project id
"""


def graph_all(query: str) -> tuple[list[dict], bool]:
    """Page through a Resource Graph query. Return (rows, complete).

    complete is False when a page could not be fetched (throttled/errored after
    retries) BEFORE the skip-token chain was exhausted — i.e. the result is
    PARTIAL. Callers that build delete-decision reference sets MUST honour this and
    fail closed; silently returning a truncated set is what causes false deletes."""
    rows: list[dict] = []
    skip: str | None = None
    while True:
        args = ["graph", "query", "--first", "1000", "-q", query]
        if skip:
            args += ["--skip-token", skip]
        res = az(args)
        if res is None:
            return rows, False          # dropped a page mid-chain -> INCOMPLETE
        rows.extend(res.get("data", []))
        skip = res.get("skip_token")
        if not skip:
            return rows, True           # skip chain exhausted -> COMPLETE
    # unreachable


def _res_type(resource_id: str) -> str:
    """'/subscriptions/…/providers/<ns>/<type>/<name>[…]' -> '<ns>/<type>' (lower)."""
    parts = (resource_id or "").strip("/").split("/")
    if "providers" in parts:
        i = parts.index("providers")
        if i + 2 < len(parts):
            return f"{parts[i + 1]}/{parts[i + 2]}".lower()
    return ""


def build_live_resource_ids(source_types: set[str]) -> tuple[set[str], bool]:
    """Live-resource id set for the given ARM types (lowercased). Used to confirm
    whether a backup item's sourceResourceId still exists. Returns (ids, complete)."""
    types = sorted(t for t in source_types if t)
    if not types:
        return set(), True
    quoted = ", ".join(f"'{t}'" for t in types)
    query = f"resources | where type in~ ({quoted}) | project id"
    rows, complete = graph_all(query)
    return {(r.get("id") or "").lower() for r in rows if r.get("id")}, complete


def _vault_of(child_id: str) -> str:
    """Parent vault id (lowercased) of a vault-scoped child resource id."""
    lid = (child_id or "").lower()
    for marker in ("/backupfabrics/", "/replicationfabrics/"):
        if marker in lid:
            return lid.split(marker, 1)[0]
    return lid


def vault_delete_blockers(vault_meta: dict) -> list[str]:
    """Vault-level conditions that block/gate deleting backup DATA (not the item's
    waste status): immutability (Locked/Unlocked) and Multi-User Authorization. A
    delete_backup_data action against such a vault would fail or need extra auth, so
    these demote a would-be delete to review."""
    blockers: list[str] = []
    imm = (vault_meta.get("immutability") or "").lower()
    if imm in IMMUTABILITY_BLOCKERS:
        blockers.append(f"vault immutability={vault_meta.get('immutability')}")
    if (vault_meta.get("mua") or "").lower() == "enabled":
        blockers.append("vault multi-user authorization (Resource Guard)")
    return blockers


# ── Guardrails: tags, locks ───────────────────────────────────────────────────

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


# Effective locks are checked at THREE scopes — the resource, its resource group,
# and its subscription — because a CanNotDelete/ReadOnly lock INHERITS downward.
# For a backup item the resource group is the vault's RG, so the RG/subscription
# scopes catch a lock placed on the vault's RG or the subscription. Scope results
# are cached — many items share an RG/sub.
_LOCK_API = "api-version=2016-09-01"
_lock_scope_cache: dict[str, tuple[list[str], bool]] = {}
_lock_cache_lock = threading.Lock()


def _locks_at_scope(url: str) -> tuple[list[str], bool]:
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
    """Return (effective_lock_names, ok), honouring locks that apply by INHERITANCE
    — checked at the resource, its resource group, and its subscription. Best-effort:
    an unreadable scope is skipped, not treated as locked."""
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


def apply_lock_vetoes(recs: list[dict]) -> None:
    """Parallel 3-scope lock lookup; append a 'resource lock (...)' veto to any rec
    whose resource id (or its RG/subscription) carries a CanNotDelete/ReadOnly lock.
    Used for both backup items and empty vaults (a lock blocks a vault delete too)."""
    def add_lock(c: dict) -> None:
        names, _ = get_locks(c["id"])
        if names:
            c["vetoes"] = list(c.get("vetoes", [])) + [f"resource lock ({', '.join(names)})"]

    with ThreadPoolExecutor(max_workers=MAX_GUARD_WORKERS) as ex:
        futs = [ex.submit(add_lock, c) for c in recs]
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception:
                pass


# ── Classification ────────────────────────────────────────────────────────────

def _parse_iso(s: str) -> datetime | None:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None


def _truthy(s: Any) -> bool:
    return str(s).strip().lower() == "true"


# category -> (action, confidence). Only STOPPED_SOURCE_LIVE (source present, backups
# deliberately frozen) is a delete; every riskier sub-case is review.
CATEGORY_RULE = {
    "STOPPED_SOURCE_LIVE":     ("delete_backup_data",              "MEDIUM"),
    "ORPHANED_SOURCE_DELETED": ("review_backup_item",              "LOW"),
    "BACKUPS_SUSPENDED":       ("review_backup_item",              "LOW"),
    "PROTECTION_ERROR":        ("review_backup_item",              "LOW"),
    "STOPPED_UNVERIFIED":      ("review_backup_item",              "LOW"),
    "KEEP_VETO":               ("review_backup_item",              "LOW"),
    "EMPTY_VAULT":             ("delete_recovery_services_vault",  "LOW"),
    "EMPTY_VAULT_KEEP":        ("review_recovery_services_vault",  "LOW"),
}

# Risk order for sorting the list safest/most-actionable first.
CATEGORY_RISK = {"STOPPED_SOURCE_LIVE": 0, "ORPHANED_SOURCE_DELETED": 1,
                 "BACKUPS_SUSPENDED": 2, "PROTECTION_ERROR": 3, "STOPPED_UNVERIFIED": 4,
                 "KEEP_VETO": 5, "EMPTY_VAULT": 6, "EMPTY_VAULT_KEEP": 7}


def classify(item: dict, live_ids: set[str], live_complete: bool,
             now: datetime, min_age_days: int
             ) -> tuple[str, str, str, int | None, bool | None, str]:
    """Return (status, category, reason, age_days, source_exists, source_evidence).

    status is an EXCLUDE_* guardrail code or "CANDIDATE". For a CANDIDATE the
    remaining fields drive CATEGORY_RULE. Hard tag/lock/immutability vetoes are
    layered on later (KEEP_VETO) once vault + lock metadata has been read."""
    state = (item.get("protectionState") or "").lower()
    mgmt  = (item.get("backupManagementType") or "").lower()

    # last activity age (recovery point preferred, else last backup attempt).
    rp = _parse_iso(item.get("lastRecoveryPoint"))
    lb = _parse_iso(item.get("lastBackupTime"))
    recent = max([t for t in (rp, lb) if t], default=None)   # default=None -> never crashes
    age_days = (now - recent).days if recent else None

    # ── exclusion guardrails ────────────────────────────────────────────────
    if _truthy(item.get("isScheduledForDeferredDelete")):
        return "SOFT_DELETED", "", "already scheduled for deferred (soft) delete", age_days, None, "n/a"
    if state in TRANSIENT_STATES:
        return "TRANSIENT_STATE", "", f"transient state {item.get('protectionState')}", age_days, None, "n/a"

    # ── source existence (authoritative flag first, then live cross-check) ────
    src = (item.get("sourceResourceId") or "").lower()
    is_native = mgmt in AZURE_NATIVE_MGMT
    # For Azure Files, sourceResourceId is the STORAGE ACCOUNT, not the protected file
    # share — so the account existing does NOT prove the share exists (account-level only).
    is_share = mgmt == "azurestorage"
    if _truthy(item.get("isDatasourceDeleted")):
        src_exists: bool | None = False
        verified = True
    elif is_native and src:
        present = src in live_ids
        # Presence is trustworthy even under incomplete paging (we saw it). Absence
        # is only trustworthy when the live set was fully fetched — fail closed.
        src_exists = True if present else (False if live_complete else None)
        verified = present or live_complete
    else:
        src_exists = None       # on-prem (MAB/DPM) or no source id -> unverifiable
        verified = False
    source_evidence = ("account-level" if is_share else "resource" if is_native else "unverified")

    suspended = state == "backupssuspended"
    stopped   = state in STOPPED_STATES
    errored   = state in ERROR_STATES

    # ── Protected (active) but datasource gone -> orphaned waste (bleeds fee) ─
    if state == "protected":
        if verified and src_exists is False:
            return "CANDIDATE", "ORPHANED_SOURCE_DELETED", \
                "protection active but source datasource deleted", age_days, src_exists, source_evidence
        return "HEALTHY_PROTECTED", "", "actively protected, source present", age_days, src_exists, source_evidence

    # ── Stopped / suspended / errored (retain data) — the waste signals ───────
    if stopped or errored:
        if age_days is not None and age_days < min_age_days:
            return "TOO_RECENT", "", \
                f"last activity only {age_days}d ago (< {min_age_days}d)", age_days, src_exists, source_evidence
        # source confirmed gone -> orphan (may be sole copy); the account being gone
        # also implies any Azure Files share is gone, so this is confident for shares too.
        if verified and src_exists is False:
            return "CANDIDATE", "ORPHANED_SOURCE_DELETED", \
                "source datasource deleted — retained data may be the only surviving copy", \
                age_days, src_exists, source_evidence
        # a ProtectionError on a LIVE source is usually a fixable backup failure, not waste.
        if errored:
            if src_exists is True:
                return "PROTECTION_ERROR_LIVE", "", \
                    "protection error but source still exists — likely a fixable backup failure", \
                    age_days, src_exists, source_evidence
            return "CANDIDATE", "PROTECTION_ERROR", \
                "protection in error state and source could not be verified — review", \
                age_days, src_exists, source_evidence
        # stopped/suspended with a LIVE source
        if src_exists is True:
            if suspended:
                return "CANDIDATE", "BACKUPS_SUSPENDED", \
                    "backups suspended with data retained; source exists (suspension may be deliberate)", \
                    age_days, src_exists, source_evidence
            if is_share:
                return "CANDIDATE", "STOPPED_UNVERIFIED", \
                    "protection stopped; storage account exists but file-share existence not " \
                    "verified (account-level check only)", age_days, src_exists, source_evidence
            return "CANDIDATE", "STOPPED_SOURCE_LIVE", \
                "protection stopped with data retained; source still exists", \
                age_days, src_exists, source_evidence
        # source unverifiable (on-prem / incomplete inventory)
        return "CANDIDATE", "STOPPED_UNVERIFIED", \
            "protection stopped/suspended but source could not be verified this run", \
            age_days, src_exists, source_evidence

    return "OTHER_STATE", "", f"state {item.get('protectionState')} not classified as waste", \
        age_days, src_exists, source_evidence


# ── Cost Management (one grouped call per subscription, per vault) ─────────────

VAULT_COST_TYPES = ["Microsoft.RecoveryServices/vaults", "microsoft.recoveryservices/vaults"]


def get_sub_vault_cost_map(sub_id: str, start_date: str, end_date: str
                           ) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {vault_id_lower: (cost, currency)} for every
    Recovery Services vault in the subscription (Backup cost bills at the vault)."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In", "values": VAULT_COST_TYPES,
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
    return "".join((region or "").split()).lower()


def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def _vault_name(vault_id: str) -> str:
    return (vault_id or "").rstrip("/").split("/vaults/")[-1] if "/vaults/" in (vault_id or "") \
        else (vault_id or "").rstrip("/").split("/")[-1]


def last_n_days(now: datetime, days: int) -> tuple[str, str, str]:
    start = now - timedelta(days=days)
    return (start.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"),
            f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})")


# ── Recommendation mapping ────────────────────────────────────────────────────

CATEGORY_DESC = {
    "STOPPED_SOURCE_LIVE": ("has protection STOPPED with data retained while its source "
                            "resource still exists — the retained recovery points are a "
                            "frozen historical tail that keeps billing vault storage; backups "
                            "are no longer being taken."),
    "ORPHANED_SOURCE_DELETED": ("protects a source datasource that no longer exists, so the "
                            "retained recovery points may be the ONLY surviving copy of that "
                            "data. If protection is still active it also bills a protected-"
                            "instance fee for a resource that is gone. Deleting is irreversible "
                            "— confirm the data is not needed first."),
    "BACKUPS_SUSPENDED":  ("has backups SUSPENDED with data retained while its source still "
                            "exists. Suspension can be a deliberate security/ransomware posture, "
                            "so this is flagged for review rather than deletion."),
    "PROTECTION_ERROR":   ("is in a protection-error state and its source could not be verified "
                            "— possibly an abandoned or failed backup. Review whether it should "
                            "be cleaned up."),
    "STOPPED_UNVERIFIED": ("has protection stopped/suspended but its source could not be "
                            "verified this run (on-prem/DPM item, or the resource inventory was "
                            "incompletely read), so we cannot confirm the retained data is "
                            "redundant. Re-run or verify before acting."),
    "KEEP_VETO":          ("is protected by a resource lock or protective tag — keep/investigate; "
                            "do not auto-delete."),
    "EMPTY_VAULT":        ("is a Recovery Services vault with no protected backup items — likely "
                            "leftover clutter. It may still hold backup policies or soft-deleted "
                            "items, so confirm it is truly empty before deleting."),
    "EMPTY_VAULT_KEEP":   ("is an otherwise-empty Recovery Services vault but is protected by a "
                            "resource lock, protective tag, or vault immutability / MUA — review; "
                            "do not auto-delete (the delete would fail or need extra authorization)."),
}


def to_recommendation(c: dict, days: int, min_age_days: int, window: str) -> dict:
    cur = _currency(c)
    cat = c["category"]
    action, confidence = CATEGORY_RULE[cat]
    vetoes = c.get("vetoes", [])

    monthly = c.get("monthly_saving") or 0.0
    cost_basis = c.get("cost_basis", "unknown")
    vault_name = _vault_name(c.get("vaultId", ""))
    rp = c.get("lastRecoveryPoint") or None
    age = c.get("age_days")
    del_ids = [c["id"]] if action in ("delete_backup_data", "delete_recovery_services_vault") else []
    target = {"delete_backup_data": "backup_data_deleted",
              "delete_recovery_services_vault": "removed"}.get(action, "review")

    if cat in ("EMPTY_VAULT", "EMPTY_VAULT_KEEP"):
        base = f"Recovery Services vault '{c.get('resourceName')}' — {CATEGORY_DESC.get(cat, '')}"
    else:
        kind = c.get("workloadType") or c.get("backupManagementType") or "item"
        base = (f"Azure Backup item '{c.get('resourceName')}' ({kind}"
                + (f", vault {vault_name}" if vault_name else "") + ") "
                f"— {CATEGORY_DESC.get(cat, '')}")
    if monthly > 0:
        share = " (vault-attributed share)" if cost_basis == "vault_share" else ""
        if action == "delete_backup_data":
            base += f" Deleting recovers ~{monthly:.2f} {cur}/month{share}."
        else:
            base += f" If removed after review, recovers ~{monthly:.2f} {cur}/month{share}."
    if action == "delete_backup_data":
        base += (" Note: on a soft-delete-enabled vault, deleted backup data is retained "
                 "~14 days before the storage saving realises.")
    blockers = c.get("delete_blockers") or []
    if blockers and not any(b in vetoes for b in blockers):
        base += f" Delete would be blocked by: {'; '.join(blockers)}."
    if vetoes:
        base += f" Veto: {'; '.join(vetoes)}."

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c.get("resourceName"),
        "region":           _arm_region(c.get("location", "")),
        "action":           action,
        "currentConfig": {
            "resourceType":         c.get("resourceType", "BackupProtectedItem"),
            "backupManagementType": c.get("backupManagementType") or None,
            "workloadType":         c.get("workloadType") or None,
            "protectionState":      c.get("protectionState") or None,
            "protectionStatus":     c.get("protectionStatus") or None,
            "lastBackupStatus":     c.get("lastBackupStatus") or None,
            "lastRecoveryPoint":    rp,
            "lastRecoveryPointAgeDays": age,
            "sourceResourceId":     c.get("sourceResourceId") or None,
            "sourceExists":         c.get("source_exists"),
            "sourceEvidence":       c.get("source_evidence"),
            "isArchiveEnabled":     c.get("isArchiveEnabled"),
            "vaultName":            vault_name or None,
        },
        "recommendedConfig": {
            "targetState":        target,
            "stopProtection":     action == "delete_backup_data",
            "deleteResourceIds":  del_ids,
            "requiresReview":     True,
        },
        "potentialSavings": round(monthly, 2),
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":                 SCRIPT_NAME,
            "category":               cat,
            "detectedCategory":       c.get("detected_category", cat),
            "confidence":             confidence,
            "resourceType":           c.get("resourceType", "BackupProtectedItem"),
            "backupManagementType":   c.get("backupManagementType") or None,
            "workloadType":           c.get("workloadType") or None,
            "vaultName":              vault_name or None,
            "vaultId":                c.get("vaultId") or None,
            "resourceGroup":          c.get("resourceGroup"),
            "protectionState":        c.get("protectionState") or None,
            "lastBackupStatus":       c.get("lastBackupStatus") or None,
            "lastRecoveryPoint":      rp,
            "lastRecoveryPointAgeDays": age,
            "sourceResourceId":       c.get("sourceResourceId") or None,
            "sourceExists":           c.get("source_exists"),
            "sourceEvidence":         c.get("source_evidence"),
            "isArchiveEnabled":       c.get("isArchiveEnabled"),
            "isDatasourceDeleted":    _truthy(c.get("isDatasourceDeleted")),
            "classificationReason":   c.get("reason", ""),
            "costBasis":              cost_basis,
            "vaultMonthlyCost":       c.get("vault_monthly_cost"),
            "vaultProtectedItemCount": c.get("vault_item_count"),
            "deleteBlockers":         c.get("delete_blockers", []),
            "vaultImmutability":      c.get("vault_immutability"),
            "vaultMua":               c.get("vault_mua"),
            "vetoes":                 vetoes,
            "tagNotes":               c.get("tag_notes", []),
            "minAgeDays":             min_age_days,
            "costWindowDays":         days,
            "costWindowSavings":      c.get("window_saving"),
            "annualizedSavings":      round(monthly * 365.0 / 30.0, 2) if monthly else 0.0,
            "costWindow":             window,
        },
    }


# ── Analysis ───────────────────────────────────────────────────────────────────

def analyze(args: argparse.Namespace, min_age_days: int, strict: bool
            ) -> tuple[list[dict], dict]:
    days = args.days
    now = datetime.now(timezone.utc)
    cost_start, cost_end, cost_window = last_n_days(now, days)
    LOG.log(f"Min age: {min_age_days}d | cost window: {days}d")

    excluded: list[dict] = []
    failed: list[dict] = []

    subs = get_subscriptions(args.include_disabled_subs or bool(getattr(args, "subs_file", None)))
    sub_name_by_id = {s["id"]: s["name"] for s in subs}
    active_ids = set(sub_name_by_id)

    # ── Phase 1: discovery (Resource Graph) — backup items (+ optional vaults) ─
    LOG.log("=== Phase 1: Discovery (Resource Graph) ===")
    items, items_ok = graph_all(ITEM_QUERY)
    LOG.log(f"  {len(items)} backup protected item(s); itemsComplete={items_ok}")
    if not items_ok:
        failed.append({"subscriptionId": "*", "subscriptionName": "(tenant)",
                       "phase": "discovery",
                       "error": "backup item discovery incomplete — Resource Graph paging truncated"})
        if strict:
            raise RuntimeError("item discovery incomplete and --strict set — aborting")

    # Per-vault total protected-item count (over ALL items, pre-scope) — the honest
    # denominator for equal-share cost attribution.
    vault_item_count: dict[str, int] = defaultdict(int)
    for it in items:
        vault_item_count[(it.get("vaultId") or "").lower()] += 1

    for r in items:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])
        r["resourceName"] = r.get("friendlyName") or r.get("name")
        r["resourceType"] = "BackupProtectedItem"

    # ── Subscription scoping (subs-file > sub > test > active) ────────────────
    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        for missing in sorted(wanted - {i.lower() for i in active_ids}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        items = [s for s in items if s["subscriptionId"].lower() in wanted]
    elif args.sub:
        key = args.sub.lower()
        items = [s for s in items
                 if key in s["sub_name"].lower() or key == s["subscriptionId"].lower()]
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for s in items:
            counts[s["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            items = [s for s in items if s["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        items = [s for s in items if s["subscriptionId"] in active_ids]
    LOG.log(f"Phase 1 done — {len(items)} item(s) in scope")
    in_scope_sub_ids = {s["subscriptionId"] for s in items}

    # ── Phase 1b: live-resource set for source verification (fail-closed) ─────
    source_types = {_res_type(s.get("sourceResourceId", "")) for s in items
                    if (s.get("backupManagementType") or "").lower() in AZURE_NATIVE_MGMT}
    source_types.discard("")
    live_ids, live_complete = build_live_resource_ids(source_types)
    LOG.log(f"  live-resource set: {len(live_ids)} id(s) across {len(source_types)} type(s); "
            f"complete={live_complete}")
    if not live_complete:
        failed.append({"subscriptionId": "*", "subscriptionName": "(tenant)",
                       "phase": "source-verification",
                       "error": "live-resource inventory incomplete — 'source deleted' downgraded to UNVERIFIED"})
        if strict:
            raise RuntimeError("live-resource inventory incomplete and --strict set — aborting")

    # ── Phase 2: classification (pure structural, no per-item API) ────────────
    candidates: list[dict] = []
    for s in items:
        status, category, reason, age_days, src_exists, src_evidence = classify(
            s, live_ids, live_complete, now, min_age_days)
        if status != "CANDIDATE":
            excluded.append({"id": s["id"], "reason": status, "detail": reason})
            continue
        if age_days is None:
            reason += " (no recovery point on record)"
        s.update(category=category, detected_category=category, reason=reason,
                 age_days=age_days, source_exists=src_exists, source_evidence=src_evidence)
        candidates.append(s)
    LOG.log(f"Phase 2 done — {len(candidates)} candidate item(s) after guardrails")

    # ── Vault metadata: security settings for delete-blocker vetoes (fetched once,
    #    tenant-wide; reused by the empty-vault scan). ─────────────────────────
    vaults_rows: list[dict] = []
    vaults_ok = True
    vault_meta_by_id: dict[str, dict] = {}
    if candidates or getattr(args, "include_empty_vaults", False):
        vaults_rows, vaults_ok = graph_all(VAULT_QUERY)
        vault_meta_by_id = {(v.get("id") or "").lower(): v for v in vaults_rows}
        if not vaults_ok:
            failed.append({"subscriptionId": "*", "subscriptionName": "(tenant)",
                           "phase": "vault-metadata",
                           "error": "vault metadata incomplete — immutability/MUA vetoes may be missed"})
            if strict:
                raise RuntimeError("vault metadata incomplete and --strict set — aborting")

    # ── Phase 2b: tag / immutability / lock vetoes -> KEEP_VETO (most protective) ─
    for c in candidates:
        vetoes, notes = tag_vetoes(c)
        vid = (c.get("vaultId") or "").lower()
        vm = vault_meta_by_id.get(vid, {})
        # Vault tags protect items: ARG protecteditems almost never carry tags, so a
        # protective / IaC tag on the parent VAULT is the real signal — merge it in.
        v_vetoes, v_notes = tag_vetoes(vm)
        vetoes = vetoes + [f"{x} (vault)" for x in v_vetoes]
        notes  = notes + [f"{n} (vault)" for n in v_notes]
        blockers = vault_delete_blockers(vm)
        c["delete_blockers"]    = blockers
        c["vault_immutability"] = vm.get("immutability") or None
        c["vault_mua"]          = vm.get("mua") or None
        # Immutability / MUA block the DELETE action itself, so they demote a would-be
        # delete to review; they do NOT relabel an item already slated for review.
        if blockers and c.get("category") == "STOPPED_SOURCE_LIVE":
            vetoes = vetoes + blockers
        # Fail-closed (matching live_complete): if vault metadata was incomplete and
        # THIS item's vault is missing, we could not check immutability/MUA — do not
        # risk an auto-delete.
        if not vaults_ok and vid not in vault_meta_by_id and c.get("category") == "STOPPED_SOURCE_LIVE":
            vetoes = vetoes + ["vault metadata unverified (fail-closed)"]
        c["vetoes"], c["tag_notes"] = vetoes, notes
    if candidates and not args.no_lock_check:
        LOG.log(f"=== Phase 2b: Lock check — 3 scopes ({MAX_GUARD_WORKERS} parallel) ===")
        apply_lock_vetoes(candidates)

    for c in candidates:
        if c.get("vetoes"):
            c["category"] = "KEEP_VETO"
            c["reason"] = f"{'; '.join(c['vetoes'])} (looked: {c['detected_category']})"

    # ── Phase 3: cost (one grouped Cost Management call per subscription) ──────
    subs_with = sorted({c["subscriptionId"] for c in candidates})
    cost_maps: dict[str, dict[str, tuple[float, str]]] = {}
    if subs_with:
        LOG.log(f"=== Phase 3: Cost — {len(subs_with)} sub(s) ===")
        lock = threading.Lock()

        def fetch_cost(sid: str) -> None:
            cmap = get_sub_vault_cost_map(sid, cost_start, cost_end)
            with lock:
                cost_maps[sid] = cmap
            LOG.log(f"  [{sub_name_by_id.get(sid, sid)[:30]}] {len(cmap)} vault(s) priced")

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

    # Attribute each vault's billed cost as an EQUAL SHARE across its protected items.
    for c in candidates:
        vid = (c.get("vaultId") or "").lower()
        vcost, vcur = cost_maps.get(c["subscriptionId"], {}).get(vid, (0.0, "N/A"))
        n_items = max(vault_item_count.get(vid, 0), 1)
        vault_monthly = vcost * 30.0 / days if days else 0.0
        share_monthly = vault_monthly / n_items if vault_monthly else 0.0
        c["currency"]           = vcur
        c["vault_monthly_cost"] = round(vault_monthly, 2) if vault_monthly else 0.0
        c["vault_item_count"]   = vault_item_count.get(vid, 0)
        c["monthly_saving"]     = round(share_monthly, 2)
        c["window_saving"]      = round(vcost / n_items, 2) if vcost else 0.0
        c["cost_basis"]         = "vault_share" if vault_monthly > 0 else "unknown"

    # ── Phase 4: empty vaults (opt-in) ────────────────────────────────────────
    # Deletable-empty means NO backup items AND no other vault-scoped children that
    # block a vault delete: registered protection containers or ASR replication items.
    # (Backup jobs / alerts / default policies do NOT block deletion.) Fail closed: if
    # the blocker inventory is incomplete, skip empty-vault recs entirely — never risk
    # recommending deletion of a live DR/ASR vault.
    empty_vault_recs: list[dict] = []
    if getattr(args, "include_empty_vaults", False):
        LOG.log("=== Phase 4: Empty-vault scan ===")
        blocker_rows, blockers_ok = graph_all(VAULT_BLOCKER_QUERY)
        if not (vaults_ok and blockers_ok):
            failed.append({"subscriptionId": "*", "subscriptionName": "(tenant)",
                           "phase": "vault-emptiness",
                           "error": "vault/blocker inventory incomplete — empty-vault scan skipped (fail-closed)"})
            if strict:
                raise RuntimeError("vault/blocker inventory incomplete and --strict set — aborting")
            LOG.log("  WARNING: vault/blocker inventory incomplete — skipping empty-vault recs (fail-closed).")
        else:
            blocked = {_vault_of(r.get("id", "")) for r in blocker_rows if r.get("id")}
            non_empty = {vid for vid, n in vault_item_count.items() if n > 0} | blocked
            wanted = load_subs_file(args.subs_file) if getattr(args, "subs_file", None) else None
            for v in vaults_rows:
                vid = (v.get("id") or "").lower()
                if vid in non_empty:
                    continue
                if wanted is not None:
                    if v["subscriptionId"].lower() not in wanted:
                        continue
                elif args.sub:
                    key = args.sub.lower()
                    sn = sub_name_by_id.get(v["subscriptionId"], "")
                    if key not in sn.lower() and key != v["subscriptionId"].lower():
                        continue
                elif args.test:
                    if v["subscriptionId"] not in in_scope_sub_ids:
                        continue
                elif not args.include_disabled_subs and v["subscriptionId"] not in active_ids:
                    continue
                # Empty vaults go through the SAME veto machinery as items: tag vetoes
                # (the vault's OWN tags), immutability/MUA blockers, and (below) locks.
                tagv, notes = tag_vetoes(v)
                blockers = vault_delete_blockers(v)
                rec = {
                    "id": v["id"], "subscriptionId": v["subscriptionId"],
                    "sub_name": sub_name_by_id.get(v["subscriptionId"], v["subscriptionId"][:8]),
                    "resourceName": v.get("name"), "resourceType": "RecoveryServicesVault",
                    "location": v.get("location", ""), "resourceGroup": v.get("resourceGroup"),
                    "vaultId": v["id"], "category": "EMPTY_VAULT",
                    "detected_category": "EMPTY_VAULT",
                    "reason": "no backup items, registered containers, or ASR replication items in this vault",
                    "vault_item_count": 0, "monthly_saving": 0.0, "window_saving": 0.0,
                    "cost_basis": "free_clutter", "currency": "N/A",
                    "vetoes": list(tagv) + list(blockers), "tag_notes": notes,
                    "delete_blockers": blockers,
                    "vault_immutability": v.get("immutability") or None,
                    "vault_mua": v.get("mua") or None,
                }
                empty_vault_recs.append(rec)
            # A CanNotDelete lock (or MUA/immutability/tag) blocks a vault delete too.
            if empty_vault_recs and not args.no_lock_check:
                LOG.log(f"  empty-vault lock check ({len(empty_vault_recs)} vault(s)) …")
                apply_lock_vetoes(empty_vault_recs)
            # Demote any vetoed/blocked/locked empty vault: review, never auto-delete.
            for rec in empty_vault_recs:
                if rec.get("vetoes"):
                    rec["category"] = "EMPTY_VAULT_KEEP"
                    rec["reason"] = f"{'; '.join(rec['vetoes'])} (otherwise empty)"
            n_del = sum(1 for r in empty_vault_recs if r["category"] == "EMPTY_VAULT")
            LOG.log(f"  {len(empty_vault_recs)} empty vault(s) — {n_del} deletable, "
                    f"{len(empty_vault_recs) - n_del} kept for review")

    # ── Build recommendations ────────────────────────────────────────────────
    all_candidates = candidates + empty_vault_recs
    recommendations = [to_recommendation(c, days, min_age_days, cost_window) for c in all_candidates]
    recommendations.sort(key=lambda r: (CATEGORY_RISK.get(r["metadata"]["category"], 9),
                                        -(r["potentialSavings"] or 0.0)))

    # Per-currency rollup. NEVER sum potentialSavings across currencies — bucket by
    # currency. savingsByCurrency is authoritative; the flat headline reports the
    # single largest currency only and sets multiCurrency.
    by_currency: dict[str, dict[str, float]] = defaultdict(lambda: {"reviewable": 0.0, "deletable": 0.0})
    for r in recommendations:
        s = r["potentialSavings"] or 0.0
        if not s or r["currency"] in ("N/A", ""):
            continue
        b = by_currency[r["currency"]]
        b["reviewable"] += s
        if r["action"] == "delete_backup_data":
            b["deletable"] += s
    savings_by_currency = {c: {k: round(v, 2) for k, v in b.items()} for c, b in by_currency.items()}
    if savings_by_currency:
        currency = max(savings_by_currency, key=lambda c: savings_by_currency[c]["reviewable"])
    else:
        currency = next((r["currency"] for r in recommendations if r["currency"] not in ("N/A", "")), "USD")
    savings_reviewable = savings_by_currency.get(currency, {}).get("reviewable", 0.0)
    savings_deletable = savings_by_currency.get(currency, {}).get("deletable", 0.0)
    multi_currency = len(savings_by_currency) > 1

    by_cat: dict[str, int] = defaultdict(int)
    by_action: dict[str, int] = defaultdict(int)
    for r in recommendations:
        by_cat[r["metadata"]["category"]] += 1
        by_action[r["action"]] += 1
    excl_counts: dict[str, int] = defaultdict(int)
    for e in excluded:
        excl_counts[e["reason"]] += 1

    metadata = {
        "script":                  SCRIPT_NAME,
        "window":                  cost_window,
        "windowDays":              days,
        "minAgeDays":              min_age_days,
        "itemsScanned":            len(items),
        "referenceDataComplete":   items_ok and live_complete,
        "liveResourceIds":         len(live_ids),
        "recommendations":         len(recommendations),
        "reviewableMonthlySaving": round(savings_reviewable, 2),
        "deletableMonthlySaving":  round(savings_deletable, 2),
        "currency":                currency,
        "multiCurrency":           multi_currency,
        "savingsByCurrency":       savings_by_currency,
        "byCategory":              dict(by_cat),
        "byAction":                dict(by_action),
        "excludedByGuardrail":     dict(excl_counts),
        "emptyVaultScan":          bool(getattr(args, "include_empty_vaults", False)),
        "lockCheck":               not args.no_lock_check,
        "strict":                  strict,
        "failedSubscriptions":     failed,
    }
    LOG.log(f"Backup cleaner: {len(recommendations)} rec(s) — "
            f"{by_action.get('delete_backup_data', 0)} delete / "
            f"{by_action.get('review_backup_item', 0)} review / "
            f"{by_action.get('delete_recovery_services_vault', 0)} empty-vault "
            f"({by_action.get('review_recovery_services_vault', 0)} kept for review); "
            f"~{savings_reviewable:.2f} {currency}/mo reviewable "
            f"(~{savings_deletable:.2f} auto-deletable)"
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
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


# ── CLI ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Emit WASTED Azure Backup protected-item recommendations as JSON "
                    "(delete clean stopped items; review orphaned/sole-copy/locked).")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--min-age-days", type=int, default=DEFAULT_MIN_AGE_DAYS,
                   help=f"Only surface stopped items whose last recovery point is at least this "
                        f"many days old (default {DEFAULT_MIN_AGE_DAYS}).")
    p.add_argument("--include-empty-vaults", action="store_true",
                   help="Also flag Recovery Services vaults with no protected items (clutter, ~0 cost).")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-item 3-scope resource-lock lookup (faster, drops a safety veto).")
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
                   help="Abort (non-zero exit) if discovery is incomplete or any subscription fails.")
    p.add_argument("--run-id", default=None, help="runId for the envelope (default: today's date).")
    p.add_argument("--mav-name", default="", help="mavName for the envelope (default empty).")
    p.add_argument("--mav-id", default="", help="mavId for the envelope (default empty).")
    return p.parse_args()


def main() -> None:
    global _AZURE_CONFIG_DIR
    args = parse_args()

    min_age_days = max(0, args.min_age_days)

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

    try:
        recommendations, metadata = analyze(args, min_age_days, args.strict)
    except RuntimeError as exc:
        LOG.log(f"ABORT: {exc}")
        sys.exit(1)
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
        out = f"wasted_backup_items_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
