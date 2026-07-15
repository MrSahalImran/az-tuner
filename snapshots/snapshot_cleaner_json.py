#!/usr/bin/env python3
"""
snapshot_cleaner_json.py

Surfaces STALE Azure managed-disk snapshots across a tenant and emits a single
recommendation CATEGORY in the shared FinOps JSON shape — one recommendation per
snapshot. Azure sibling of the AWS EBS / GCP persistent-disk snapshot cleaners,
same output contract as redis_cleaner_json.py / lb_cleaner_json.py.

SAFETY STANCE (aligned with the AWS/GCP cleaners, plus guardrails they lack)
----------------------------------------------------------------------------
A CLEAN orphan — unreferenced by any image/gallery, not backup-managed, source disk
still present, generic name, older than --min-age-days — is emitted as
`delete_snapshot`, matching the AWS ("not associated with any AMI…") and GCP ("not
associated with any machine image…") snapshot cleaners.

But deleting a snapshot is IRREVERSIBLE, so the riskier sub-cases that AWS/GCP do
NOT distinguish are carved out to `review_snapshot` instead of delete:
  * POSSIBLE_DR          — DR / ASR / recovery / pre-change name
  * SOURCE_DISK_DELETED  — source disk gone, so it may be the ONLY surviving copy
  * KEEP_VETO            — a resource lock (any scope) or protective tag
  * REVIEW_UNVERIFIED    — reference inventory incomplete this run (fail-closed)

CATEGORY
--------
  factorKey = "cleaner_snapshot_storage"

RESOURCE TYPE COVERED
---------------------
  microsoft.compute/snapshots      managed-disk snapshots (full and incremental)

GUARDRAILS (excluded, never emitted) — surfaced as counts in category metadata:
  TOO_NEW           younger than --min-age-days (default 30)
  IN_USE_IMAGE      source of a Managed Image or a Compute Gallery image version
  BACKUP_MANAGED    AzureBackupRG_* resource group or an Azure Backup / Data
                    Protection tag (Azure's stand-in for AWS Backup/DLM/GCP schedule)
  ACTIVE_SAS        being read/written right now (diskState Active*)
  COPY_IN_PROGRESS  an incremental copy not yet 100% complete
  NO_TIMESTAMP      no creation timestamp to age it

EMITTED CATEGORIES (risk-ranked safest-first)
  ORPHANED             unreferenced, source disk still exists       delete_snapshot
  SOURCE_DISK_DELETED  source disk gone — may be the ONLY copy      review_snapshot
  POSSIBLE_DR          name matches DR/ASR/recovery/pre-change       review_snapshot
  KEEP_VETO            resource lock (any scope) or protective tag   review_snapshot
  REVIEW_UNVERIFIED    reference inventory incomplete this run       review_snapshot

FAIL-CLOSED DISCOVERY
---------------------
The reference sets a delete decision rests on (live disks, image/gallery refs) are
paged from Resource Graph. If any page is dropped (throttling), the sets are
INCOMPLETE and "unreferenced"/"source disk deleted" can no longer be trusted — so
affected snapshots are downgraded to REVIEW_UNVERIFIED rather than risk a false
delete. --strict aborts the whole run instead. (Contrast: the earlier design let a
truncated page silently produce HIGH-confidence deletes.)

COST / INCREMENTAL NOTE
-----------------------
Azure bills incremental snapshots on the CONSUMED DELTA, not the provisioned disk
size. We take recoverable cost straight from Cost Management (already delta-aware)
and only fall back to size×rate for FULL snapshots that Cost Management didn't
price — never for incrementals, which would over-state.

USAGE
-----
  AZURE_CONFIG_DIR=~/.itron az login
  python3 snapshot_cleaner_json.py --config-dir ~/.itron            # envelope JSON
  python3 snapshot_cleaner_json.py --test
  python3 snapshot_cleaner_json.py --category-json-output snap.json  # category only (wrapper)
"""

import argparse
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any

# ── Category identity ─────────────────────────────────────────────────────────
FACTOR_KEY = "cleaner_snapshot_storage"
SCRIPT_NAME = "snapshot_cleaner_json.py"

# ── Concurrency knobs ────────────────────────────────────────────────────────
MAX_GUARD_WORKERS = 8    # parallel resource-lock lookups
MAX_COST_WORKERS  = 4    # parallel Cost Management (one worker per subscription)

CM_TENANT_RPM  = 20      # Cost Management: 20 calls/min/tenant (Azure hard limit)
CM_SUB_RPM     = 4       # Cost Management: 4 calls/min/subscription (Azure hard limit)
MAX_RETRIES    = 6
RETRY_BASE_SEC = 15.0

# ── Staleness knob ────────────────────────────────────────────────────────────
DEFAULT_MIN_AGE_DAYS = 30   # never surface a snapshot younger than this

# Snapshot storage list price (USD/GB-month) — FALLBACK estimate only, used when
# Cost Management returns no billed cost AND the snapshot is FULL (not incremental).
SNAPSHOT_GB_RATE = {"standard_lrs": 0.05, "standard_zrs": 0.0627, "premium_lrs": 0.12}
DEFAULT_GB_RATE = 0.05

# Tags that mean "leave it alone" (hard veto) and "managed by code" (hard veto).
PROTECT_TAG_TOKENS = {
    "do-not-delete", "donotdelete", "dnd", "keep", "preserve",
    "dr", "disaster", "standby", "failover", "golden", "baseline",
}
IAC_TAG_TOKENS = {"terraform", "bicep", "pulumi", "iac", "managed-by", "managedby", "arm-template"}
NOTE_TAG_KEYS = {"owner", "team", "costcenter", "cost-center", "env", "environment"}

# Strong DR / intentional-restore-point NAME signals, matched WHOLE-TOKEN (so
# 'android'/'hydra' don't hit 'dr', and 'replicaset' doesn't hit 'replica').
DR_STRONG_TOKENS = {
    "asr", "dr", "disaster", "recovery", "restore", "failover",
    "standby", "replica", "rollback", "checkpoint",
}
# LONG strong tokens that are ALSO safe to match GLUED (no delimiter) — catches
# 'restorepoint01', 'drfailovercopy', 'recoverysnap'. Each is long/specific enough
# to have no benign-substring collisions. Deliberately EXCLUDES the short tokens
# (asr, dr — would hit android/hydra/hundred) AND 'replica' (would hit k8s
# 'replicaset'/'replication'); those stay whole-token via DR_STRONG_TOKENS.
DR_STRONG_GLUED = {"disaster", "recovery", "restore", "failover",
                   "standby", "rollback", "checkpoint"}
DR_GLUED_TOKENS = ("prechange", "preupgrade", "predeploy", "prepatch",
                   "beforeupdate", "beforeupgrade", "beforepatch")

# Backup-management signals (Azure stand-in for AWS Backup/DLM / GCP schedule).
BACKUP_RG_PREFIXES = ("azurebackuprg",)
BACKUP_TAG_TOKENS  = ("azure-backup", "azurebackup", "dataprotection",
                      "backupvault", "recoveryservices")
# diskState values that mean the snapshot is being read/written right now.
ACTIVE_DISK_STATES = {"activesas", "activeupload", "readytoupload"}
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

SNAPSHOT_QUERY = """
resources
| where type =~ 'microsoft.compute/snapshots'
| project id, name, subscriptionId, resourceGroup, location, tags,
          timeCreated       = tostring(properties.timeCreated),
          diskSizeGb        = toint(properties.diskSizeGB),
          incremental       = tobool(properties.incremental),
          diskState         = tostring(properties.diskState),
          osType            = tostring(properties.osType),
          completionPercent = todouble(properties.completionPercent),
          createOption      = tostring(properties.creationData.createOption),
          sourceResourceId  = tostring(properties.creationData.sourceResourceId),
          sourceUri         = tostring(properties.creationData.sourceUri),
          skuName           = tostring(sku.name),
          provisioningState = tostring(properties.provisioningState)
"""

IMAGE_QUERY = """
resources
| where type =~ 'microsoft.compute/images'
| project subscriptionId,
          osSnap    = tostring(properties.storageProfile.osDisk.snapshot.id),
          dataDisks = properties.storageProfile.dataDisks
"""

GALLERY_VERSION_QUERY = """
resources
| where type =~ 'microsoft.compute/galleries/images/versions'
| project subscriptionId,
          src            = tostring(properties.storageProfile.source.id),
          osSrc          = tostring(properties.storageProfile.osDiskImage.source.id),
          dataDiskImages = properties.storageProfile.dataDiskImages
"""

DISK_QUERY = """
resources
| where type =~ 'microsoft.compute/disks'
| project id
"""


def graph_all(query: str) -> tuple[list[dict], bool]:
    """Page through a Resource Graph query. Return (rows, complete).

    complete is False when a page could not be fetched (throttled/errored after
    retries) BEFORE the skip-token chain was exhausted — i.e. the result is
    PARTIAL. Callers that build delete-decision reference sets MUST honour this and
    fail closed; silently returning a truncated set is what caused false deletes."""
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


def build_image_refs(rows: list[dict]) -> set[str]:
    """Snapshot IDs referenced by any managed image (os disk or a data disk)."""
    refs: set[str] = set()
    for r in rows:
        os_snap = (r.get("osSnap") or "").lower()
        if os_snap:
            refs.add(os_snap)
        for dd in (r.get("dataDisks") or []):
            sid = ((dd.get("snapshot") or {}).get("id") or "").lower()
            if sid:
                refs.add(sid)
    return refs


def build_gallery_refs(rows: list[dict]) -> set[str]:
    """Snapshot IDs that source any Compute Gallery image version (snapshot sources
    only — a version can also come from a disk/VM, which does not protect us)."""
    refs: set[str] = set()
    for r in rows:
        for key in ("src", "osSrc"):
            v = (r.get(key) or "").lower()
            if v and "/snapshots/" in v:
                refs.add(v)
        for dd in (r.get("dataDiskImages") or []):
            sid = ((dd.get("source") or {}).get("id") or "").lower()
            if sid and "/snapshots/" in sid:
                refs.add(sid)
    return refs


def build_disk_ids(rows: list[dict]) -> set[str]:
    return {(r.get("id") or "").lower() for r in rows if r.get("id")}


# ── Guardrails: backup management, tags, DR names, locks ──────────────────────

def tags_of(resource: dict) -> dict[str, str]:
    return {str(k).lower(): str(v).lower() for k, v in (resource.get("tags") or {}).items()}


def is_backup_managed(snap: dict) -> bool:
    """AzureBackupRG_* resource group (VM Backup instant restore) or an Azure Backup
    / Data Protection tag (Disk Backup). No extra API calls."""
    rg = (snap.get("resourceGroup") or "").lower()
    if any(rg.startswith(p) for p in BACKUP_RG_PREFIXES):
        return True
    tags = tags_of(snap)
    blob = " ".join(f"{k}={v}" for k, v in tags.items())
    return any(tok in blob for tok in BACKUP_TAG_TOKENS)


def _name_tokens(name: str) -> set[str]:
    return set(re.split(r"[^a-z0-9]+", (name or "").lower()))


def dr_named(name: str) -> bool:
    """True if the snapshot NAME looks like a DR / ASR / recovery / pre-change point.
    Whole-token match for short tokens (asr, dr) so 'android' / 'hydra' don't hit."""
    if _name_tokens(name) & DR_STRONG_TOKENS:
        return True
    glued = re.sub(r"[^a-z0-9]+", "", (name or "").lower())
    return any(tok in glued for tok in DR_GLUED_TOKENS) \
        or any(tok in glued for tok in DR_STRONG_GLUED)


def tag_vetoes(resource: dict) -> tuple[list[str], list[str]]:
    """Return (hard_veto_reasons, info_notes) derived from a snapshot's tags."""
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
# The RG/subscription lists use $filter=atScope() so a lock on a sibling resource
# does not count. Scope results are cached — many snapshots share an RG/sub.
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


# ── Classification ────────────────────────────────────────────────────────────

def _parse_iso(s: str) -> datetime | None:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None


def source_type(snap: dict) -> str:
    """'disk' | 'snapshot' | 'blob' | 'unknown' — what the snapshot was made from."""
    src = (snap.get("sourceResourceId") or "").lower()
    if "/microsoft.compute/disks/" in src:
        return "disk"
    if "/microsoft.compute/snapshots/" in src:
        return "snapshot"
    if snap.get("sourceUri") or (snap.get("createOption") or "").lower() == "import":
        return "blob"
    return "unknown"


# category -> action. A CLEAN orphan (unreferenced, not backup-managed, source disk
# present, generic name) is a delete — matching the AWS ("not associated with any
# AMI…") and GCP ("not associated with any machine image…") cleaners. The riskier
# sub-cases those engines don't distinguish are carved out to review instead.
CATEGORY_RULE = {
    "ORPHANED":            "delete_snapshot",
    "SOURCE_DISK_DELETED": "review_snapshot",
    "POSSIBLE_DR":         "review_snapshot",
    "REVIEW_UNVERIFIED":   "review_snapshot",
    "KEEP_VETO":           "review_snapshot",
}

# Risk order for sorting the review list safest-first (replaces the old confidence
# sort key): ORPHANED (disk alive) < SOURCE_DISK_DELETED/POSSIBLE_DR (sole copy / DR)
# < KEEP_VETO (locked) < REVIEW_UNVERIFIED (couldn't verify).
CATEGORY_RISK = {"ORPHANED": 0, "SOURCE_DISK_DELETED": 1, "POSSIBLE_DR": 2,
                 "KEEP_VETO": 3, "REVIEW_UNVERIFIED": 4}


def classify(snap: dict, image_refs: set[str], gallery_refs: set[str],
             live_disk_ids: set[str], refs_complete: bool,
             now: datetime, min_age_days: int
             ) -> tuple[str, str, str, str, int | None, bool | None]:
    """Return (status, category, action, reason, age_days, source_exists).

    status is an EXCLUDE_* guardrail code or "CANDIDATE". For a CANDIDATE, the
    remaining fields are populated (see CATEGORY_RULE). Hard tag/lock vetoes are
    layered on later (KEEP_VETO) once locks have been read."""
    sid = (snap.get("id") or "").lower()

    created = _parse_iso(snap.get("timeCreated"))
    age_days = (now - created).days if created else None

    # ── exclusion guardrails ────────────────────────────────────────────────
    if age_days is None:
        return "NO_TIMESTAMP", "", "", "no timeCreated on snapshot", None, None
    if age_days < min_age_days:
        return "TOO_NEW", "", "", f"only {age_days}d old (< {min_age_days}d)", age_days, None
    ds = (snap.get("diskState") or "").lower()
    if ds in ACTIVE_DISK_STATES:
        return "ACTIVE_SAS", "", "", f"diskState={snap.get('diskState')} (in use)", age_days, None
    cp = snap.get("completionPercent")
    if cp is not None and cp < 100:
        return "COPY_IN_PROGRESS", "", "", f"copy {cp:.0f}% complete", age_days, None
    # PRESENCE in a ref set is valid even under incomplete paging (we saw it).
    if sid in image_refs:
        return "IN_USE_IMAGE", "", "", "source of a managed image", age_days, None
    if sid in gallery_refs:
        return "IN_USE_IMAGE", "", "", "source of a gallery image version", age_days, None
    if is_backup_managed(snap):
        return "BACKUP_MANAGED", "", "", "managed by Azure Backup / Disk Backup", age_days, None

    # ── candidate: risk-rank, protective-first ──────────────────────────────
    stype = source_type(snap)
    src = (snap.get("sourceResourceId") or "").lower()
    src_exists = (src in live_disk_ids) if stype == "disk" else None

    def rule(cat, reason, se=src_exists):
        return "CANDIDATE", cat, CATEGORY_RULE[cat], reason, age_days, se

    # 1) DR / recovery names win outright — most likely an intentional restore point.
    if dr_named(snap.get("name", "")):
        return rule("POSSIBLE_DR",
                    "name matches a DR/ASR/recovery/pre-change pattern")
    # 2) can't trust "unreferenced"/"disk deleted" if the inventory was truncated.
    if not refs_complete:
        return rule("REVIEW_UNVERIFIED",
                    "reference/disk inventory incomplete this run — could not verify")
    # 3) source disk gone -> possibly the ONLY surviving copy.
    if stype == "disk" and not src_exists:
        return rule("SOURCE_DISK_DELETED",
                    "source disk deleted — may be the only surviving copy")
    # 4) generic stale unreferenced snapshot (a snapshot is still a backup).
    return rule("ORPHANED",
                "not referenced by any image/gallery and not backup-managed")


# ── Cost Management (one grouped call per subscription) ────────────────────────

SNAPSHOT_COST_TYPES = ["Microsoft.Compute/snapshots", "microsoft.compute/snapshots"]


def get_sub_cost_map(sub_id: str, start_date: str, end_date: str) -> dict[str, tuple[float, str]]:
    """ONE Cost Management call -> {resource_id_lower: (cost, currency)} for every
    snapshot in the subscription. Already reflects incremental (delta) billing."""
    body = {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start_date}T00:00:00Z", "to": f"{end_date}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceId"}],
            "filter": {"dimensions": {
                "name": "ResourceType", "operator": "In", "values": SNAPSHOT_COST_TYPES,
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
    return cmap.get(resource_id.lower(), (0.0, "N/A"))


# ── Helpers ───────────────────────────────────────────────────────────────────

def _arm_region(region: str) -> str:
    return "".join((region or "").split()).lower()


def _currency(c: dict) -> str:
    cur = c.get("currency")
    return cur if cur not in (None, "", "N/A") else "USD"


def estimate_monthly(snap: dict, billed_monthly: float) -> tuple[float, str]:
    """Prefer Cost Management (delta-aware). Fall back to size×rate ONLY for FULL
    snapshots — an incremental's real footprint is not in Resource Graph."""
    if billed_monthly and billed_monthly > 0:
        return round(billed_monthly, 2), "billed"
    if snap.get("incremental"):
        return 0.0, "unknown_incremental"
    size = snap.get("diskSizeGb") or 0
    rate = SNAPSHOT_GB_RATE.get((snap.get("skuName") or "").lower(), DEFAULT_GB_RATE)
    return round(size * rate, 2), "estimated_full"


def last_n_days(now: datetime, days: int) -> tuple[str, str, str]:
    start = now - timedelta(days=days)
    return (start.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"),
            f"Last {days} days ({start:%Y-%m-%d} to {now:%Y-%m-%d})")


# ── Recommendation mapping ────────────────────────────────────────────────────

# Human wording per category (the clause after the snapshot identity).
CATEGORY_DESC = {
    "ORPHANED":            ("is not associated with any managed image or gallery image "
                            "version, is not managed by Azure Backup / Disk Backup, and "
                            "is older than the staleness threshold."),
    "SOURCE_DISK_DELETED": ("was taken from a managed disk that no longer exists, so it "
                            "may be the ONLY surviving copy of that data. Deleting it is "
                            "irreversible — verify the data is not needed first."),
    "POSSIBLE_DR":         ("has a name matching a DR / ASR / recovery / pre-change "
                            "pattern — very likely an intentional recovery point. Do NOT "
                            "delete without confirming with the workload owner."),
    "REVIEW_UNVERIFIED":   ("could not be verified this run — the image/gallery/disk "
                            "inventory was incompletely read (throttling), so we cannot "
                            "confirm it is unreferenced. Re-run before acting."),
    "KEEP_VETO":           ("is protected by a resource lock or protective tag — "
                            "keep/investigate; do not auto-delete."),
}


def to_recommendation(c: dict, days: int, min_age_days: int, window: str) -> dict:
    cur = _currency(c)
    cost = c.get("cost") or 0.0
    billed_monthly = cost * 30.0 / days if days else 0.0
    monthly, cost_basis = estimate_monthly(c, billed_monthly)

    cat        = c["category"]
    action     = c["action"]
    vetoes     = c.get("vetoes", [])
    sku  = c.get("skuName") or ""
    size = c.get("diskSizeGb")
    kind = "incremental" if c.get("incremental") else "full"
    created_on = c["created"].strftime("%Y-%m-%d") if c.get("created") else None
    stype = c.get("source_type", "unknown")
    del_ids = [c["id"]] if action == "delete_snapshot" else []
    target  = "removed" if action == "delete_snapshot" else "review"

    size_txt = f"{size} GiB" if size is not None else "unknown size"
    base = (f"Managed-disk snapshot '{c['name']}' ({sku}, {size_txt}, {kind}, created "
            f"{created_on}) — {CATEGORY_DESC.get(cat, '')}")
    if monthly > 0:
        est = " (estimated from size)" if cost_basis == "estimated_full" else ""
        if action == "delete_snapshot":
            base += f" Deleting recovers ~{monthly:.2f} {cur}/month{est}."
        else:
            base += f" If deleted after review, recovers ~{monthly:.2f} {cur}/month{est}."
    elif cost_basis == "unknown_incremental":
        base += " Incremental — actual billed footprint not in Cost Management."
    if vetoes:
        base += f" Veto: {'; '.join(vetoes)}."

    return {
        "subscriptionId":   c["subscriptionId"],
        "subscriptionName": c["sub_name"],
        "resourceId":       c["id"],
        "resourceName":     c["name"],
        "region":           _arm_region(c["location"]),
        "action":           action,
        "currentConfig": {
            "resourceType":     "Snapshot",
            "sku":              sku,
            "incremental":      bool(c.get("incremental")),
            "diskSizeGb":       size,
            "osType":           c.get("osType") or None,
            "sourceType":       stype,
            "sourceResourceId": c.get("sourceResourceId") or None,
            "sourceDiskExists": c.get("source_exists") if stype == "disk" else None,
            "ageDays":          c.get("age_days"),
            "createdOn":        created_on,
        },
        "recommendedConfig": {
            "targetState":        target,
            "deleteResourceIds":  del_ids,
            "backupBeforeDelete": False,   # a snapshot IS the backup; nothing to export first
            "requiresReview":     True,
        },
        "potentialSavings": monthly,
        "currency":         cur,
        "description":      base,
        "metadata": {
            "script":               SCRIPT_NAME,
            "category":             cat,
            "detectedCategory":     c.get("detected_category", cat),
            "resourceType":         "Snapshot",
            "sku":                  sku,
            "incremental":          bool(c.get("incremental")),
            "diskSizeGb":           size,
            "osType":               c.get("osType") or None,
            "resourceGroup":        c["resourceGroup"],
            "ageDays":              c.get("age_days"),
            "createdOn":            created_on,
            "sourceType":           stype,
            "sourceResourceId":     c.get("sourceResourceId") or None,
            "sourceDiskExists":     c.get("source_exists") if stype == "disk" else None,
            "drNamePattern":        bool(dr_named(c.get("name", ""))),
            "referenceDataComplete": c.get("refs_complete", True),
            "classificationReason": c.get("reason", ""),
            "costBasis":            cost_basis,
            "vetoes":               vetoes,
            "tagNotes":             c.get("tag_notes", []),
            "minAgeDays":           min_age_days,
            "costWindowDays":       days,
            "costWindowSavings":    round(cost, 2),
            # = costWindowSavings*365/days in the billed case; estimate-safe otherwise.
            "annualizedSavings":    round(monthly * 365.0 / 30.0, 2),
            "costWindow":           window,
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

    # ── Phase 1: discovery (Resource Graph) — snapshots + reference sets ──────
    LOG.log("=== Phase 1: Discovery (Resource Graph) ===")
    snapshots, snap_ok    = graph_all(SNAPSHOT_QUERY)
    img_rows,  img_ok     = graph_all(IMAGE_QUERY)
    gal_rows,  gal_ok     = graph_all(GALLERY_VERSION_QUERY)
    disk_rows, disk_ok    = graph_all(DISK_QUERY)
    image_refs    = build_image_refs(img_rows)
    gallery_refs  = build_gallery_refs(gal_rows)
    live_disk_ids = build_disk_ids(disk_rows)
    refs_complete = img_ok and gal_ok and disk_ok
    LOG.log(f"  {len(snapshots)} snapshot(s); {len(image_refs)} image-ref, "
            f"{len(gallery_refs)} gallery-ref; {len(live_disk_ids)} live disk(s); "
            f"refsComplete={refs_complete}")

    # FAIL-CLOSED: an incomplete reference set means "unreferenced" / "source disk
    # deleted" can no longer be trusted. Record it; abort on --strict.
    if not (snap_ok and refs_complete):
        gap = ("snapshot discovery" if not snap_ok else "reference inventory")
        LOG.log(f"  WARNING: {gap} was INCOMPLETE (throttled/errored). "
                f"Affected snapshots are downgraded to REVIEW_UNVERIFIED.")
        failed.append({"subscriptionId": "*", "subscriptionName": "(tenant)",
                       "phase": "discovery",
                       "error": f"{gap} incomplete — Resource Graph paging truncated"})
        if strict:
            raise RuntimeError("discovery incomplete and --strict set — aborting")

    for r in snapshots:
        r["sub_name"] = sub_name_by_id.get(r["subscriptionId"], r["subscriptionId"][:8])

    if getattr(args, "subs_file", None):
        wanted = load_subs_file(args.subs_file)
        for missing in sorted(wanted - {i.lower() for i in active_ids}):
            LOG.log(f"WARN: requested subscription {missing} not found in this context — skipping")
        snapshots = [s for s in snapshots if s["subscriptionId"].lower() in wanted]
    elif args.sub:
        key = args.sub.lower()
        snapshots = [s for s in snapshots
                     if key in s["sub_name"].lower() or key == s["subscriptionId"].lower()]
        matched = {s["subscriptionId"] for s in snapshots}
        LOG.log(f"--sub '{args.sub}' matched {len(matched)} subscription(s), {len(snapshots)} snapshot(s)")
        if len(matched) > 1:
            names = ", ".join(sorted(sub_name_by_id.get(i, i) for i in matched))
            LOG.log(f"  NOTE: --sub '{args.sub}' spans multiple subscriptions (substring match): {names}")
    elif args.test:
        counts: dict[str, int] = defaultdict(int)
        for s in snapshots:
            counts[s["subscriptionId"]] += 1
        if counts:
            richest = max(counts, key=counts.get)
            snapshots = [s for s in snapshots if s["subscriptionId"] == richest]
            LOG.log(f"TEST MODE: '{sub_name_by_id.get(richest, richest)}'")
    else:
        snapshots = [s for s in snapshots if s["subscriptionId"] in active_ids]

    if args.incremental_only:
        snapshots = [s for s in snapshots if s.get("incremental")]
    if args.full_only:
        snapshots = [s for s in snapshots if not s.get("incremental")]
    LOG.log(f"Phase 1 done — {len(snapshots)} snapshot(s) in scope")

    # ── Phase 2: classification (pure structural, no API) ─────────────────────
    candidates: list[dict] = []
    for s in snapshots:
        status, category, action, reason, age_days, src_exists = classify(
            s, image_refs, gallery_refs, live_disk_ids, refs_complete, now, min_age_days)
        if status != "CANDIDATE":
            excluded.append({"id": s["id"], "name": s["name"], "sub_name": s["sub_name"],
                             "reason": status, "detail": reason})
            continue
        s.update(category=category, detected_category=category,
                 action=action, reason=reason, age_days=age_days, source_exists=src_exists,
                 source_type=source_type(s), created=_parse_iso(s.get("timeCreated")),
                 refs_complete=refs_complete)
        candidates.append(s)
    LOG.log(f"Phase 2 done — {len(candidates)} candidate(s) after guardrails")

    # ── Phase 2b: tag + lock vetoes -> KEEP_VETO (most protective, wins) ───────
    for c in candidates:
        vetoes, notes = tag_vetoes(c)
        c["vetoes"], c["tag_notes"] = vetoes, notes
    if candidates and not args.no_lock_check:
        LOG.log(f"=== Phase 2b: Lock check — 3 scopes ({MAX_GUARD_WORKERS} parallel) ===")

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

    for c in candidates:
        if c.get("vetoes"):
            c["category"] = "KEEP_VETO"
            c["action"]   = CATEGORY_RULE["KEEP_VETO"]
            c["reason"]   = (f"{'; '.join(c['vetoes'])} (looked: {c['detected_category']})")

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
            LOG.log(f"  [{sub_name_by_id.get(sid, sid)[:30]}] {len(cmap)} snapshot(s) priced")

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
    recommendations = [to_recommendation(c, days, min_age_days, cost_window) for c in candidates]
    recommendations.sort(key=lambda r: (CATEGORY_RISK.get(r["metadata"]["category"], 9),
                                        -(r["potentialSavings"] or 0.0)))

    # Per-currency rollup. NEVER sum potentialSavings across currencies (USD+INR+EUR
    # would be meaningless) — bucket by currency instead. savingsByCurrency is the
    # authoritative breakdown; the flat headline fields report the single largest
    # currency only (a valid number in a real currency) and set multiCurrency.
    by_currency: dict[str, dict[str, float]] = defaultdict(lambda: {"reviewable": 0.0, "deletable": 0.0})
    for r in recommendations:
        s = r["potentialSavings"] or 0.0
        if not s or r["currency"] in ("N/A", ""):
            continue
        b = by_currency[r["currency"]]
        b["reviewable"] += s
        if r["action"] == "delete_snapshot":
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
    for c in candidates:
        by_cat[c["category"]] += 1
        by_action[c["action"]] += 1
    excl_counts: dict[str, int] = defaultdict(int)
    for e in excluded:
        excl_counts[e["reason"]] += 1

    metadata = {
        "script":                 SCRIPT_NAME,
        "window":                 cost_window,
        "windowDays":             days,
        "minAgeDays":             min_age_days,
        "snapshotsScanned":       len(snapshots),
        "imageRefSnapshots":      len(image_refs),
        "galleryRefSnapshots":    len(gallery_refs),
        "liveDisks":              len(live_disk_ids),
        "referenceDataComplete":  refs_complete,
        "recommendations":        len(recommendations),
        "reviewableMonthlySaving": round(savings_reviewable, 2),
        "deletableMonthlySaving":  round(savings_deletable, 2),
        "currency":               currency,
        "multiCurrency":          multi_currency,
        "savingsByCurrency":      savings_by_currency,
        "byCategory":             dict(by_cat),
        "byAction":               dict(by_action),
        "excludedByGuardrail":    dict(excl_counts),
        "lockCheck":              not args.no_lock_check,
        "strict":                 strict,
        "failedSubscriptions":    failed,
    }
    LOG.log(f"Snapshot cleaner: {len(recommendations)} rec(s) — "
            f"{by_action.get('delete_snapshot', 0)} delete / "
            f"{by_action.get('review_snapshot', 0)} review; "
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
        description="Emit STALE Azure managed-disk snapshot recommendations as JSON "
                    "(delete clean orphans like AWS/GCP; review DR/sole-copy/locked).")
    p.add_argument("--test", action="store_true", help="Run on the single richest subscription (fast check).")
    p.add_argument("--sub", default=None, help="Target one subscription by name or ID.")
    p.add_argument("--subs-file", default=None, metavar="PATH",
                   help="Restrict to the subscription IDs listed in PATH (one per line; blank "
                        "lines and #-comments ignored). Overrides --sub/--test; scans exactly "
                        "those subs, including disabled ones.")
    p.add_argument("--days", type=int, default=30, help="Cost Management window in days (default 30).")
    p.add_argument("--min-age-days", type=int, default=DEFAULT_MIN_AGE_DAYS,
                   help=f"Only surface snapshots at least this many days old (default {DEFAULT_MIN_AGE_DAYS}).")
    kind_grp = p.add_mutually_exclusive_group()
    kind_grp.add_argument("--incremental-only", action="store_true", help="Only scan incremental snapshots.")
    kind_grp.add_argument("--full-only", action="store_true", help="Only scan full (non-incremental) snapshots.")
    p.add_argument("--no-lock-check", action="store_true",
                   help="Skip the per-snapshot 3-scope resource-lock lookup (faster, drops a safety veto).")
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
        out = f"stale_snapshots_{client}_{ts}.json"
    write_json(envelope, out)
    LOG.log(f"Envelope JSON written -> {out}")


if __name__ == "__main__":
    main()
