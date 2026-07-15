#!/usr/bin/env python3
"""
saurabh/bridge.py

Adapter that lets the master `finops_recommendations.py` treat Saurabh's
`tuner-final` engines (installable src-layout packages) as ordinary services.

Each of Saurabh's engines already emits our v2 envelope
  { runId, generatedAt, categories: [ {factorKey, recommendations, metadata} ], ... }
via `--json-output`, authenticates with AzureCliCredential backed by AZURE_CONFIG_DIR
(honours `--config-dir`), and emits `metadata.strict` + `metadata.failedSubscriptions`.

This bridge:
  * accepts the master's flag contract (--output/--days/--config-dir/--sub/--subs-file/
    --strict/--test/--include-disabled-subs),
  * translates it to each engine's CLI (--subs-file/--sub -> repeated --subscription-id,
    --days -> the engine's window flag, --output -> --json-output),
  * runs each engine of the service via `python -m <pkg>.cli` with PYTHONPATH set to
    that engine's src dir,
  * harvests each engine's category and writes ONE combined envelope to --output.

REQUIREMENTS: run under a Python that has Saurabh's deps installed
  (pydantic, httpx, loguru, azure-identity). See saurabh/README for the venv.
The engines' own source is added to PYTHONPATH per-call, so they need not be pip-installed.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
# tuner-final lives beside our repo root by default; override with SAURABH_ROOT.
ROOT = os.environ.get("SAURABH_ROOT") or os.path.join(os.path.dirname(HERE), "tuner-final")


# One engine of a service. `src` is the dir to put on PYTHONPATH (parent of the top
# package); `module` is the `python -m` target; `day_flag` maps our --days (None = omit);
# `extra` are always-on flags (e.g. suppress Excel); `factor_key` is authoritative.
def _engine(src, module, factor_key, day_flag=None, extra=()):
    return {"src": src, "module": module, "factorKey": factor_key,
            "day_flag": day_flag, "extra": list(extra)}


SERVICES = {
    "disk": [
        _engine("tuner-disk/cleaner/src",        "tuner_disk_cleaner.cli",
                "cleaner_amd_storage",        "--lookback-days"),
        _engine("tuner-disk/overprovisioned/src", "tuner_disk_overprovisioned.cli",
                "overprovisioned_amd_storage", "--lookback-days", extra=["--no-excel"]),
    ],
    "vm": [
        # VM has only --excel (opt-in, default off) — no --no-excel flag.
        _engine("tuner-vm/src", "tuner.cleaner.cli",
                "cleaner_vm_compute",        "--days"),
        _engine("tuner-vm/src", "tuner.overprovisioned.cli",
                "overprovisioned_vm_compute", "--days"),
    ],
    "natgateway": [
        _engine("tuner-nat-gateway/src", "azure_nat_cleaner.cli",
                "cleaner_ng_networking", "--lookback-days"),
    ],
    "ipaddress": [
        _engine("tuner-ip-add/src", "azure_ip_cleaner.cli",
                "cleaner_ipa_networking", None),   # uses --orphaned-days age, not a window
    ],
    "postgresql": [
        _engine("tuner-postgresql/cleaner/src",        "azure_pg_cleaner.cli",
                "cleaner_pg_database",        "--lookback-days"),
        _engine("tuner-postgresql/modernisation/src",  "azure_pg_modernisation.cli",
                "modernisation_pg_database",  None),   # EOL-based, no window
        _engine("tuner-postgresql/overprovisioned/src", "azure_pg_overprovisioned.cli",
                "overprovisioned_pg_database", "--window-days"),
    ],
}


def _log(msg):
    print(f"[bridge] {msg}", flush=True, file=sys.stderr)


def _load_sub_ids(args):
    """Resolve our --subs-file / --sub into a list of subscription IDs (empty = all)."""
    ids = []
    if args.subs_file:
        with open(os.path.expanduser(args.subs_file), "r", encoding="utf-8") as f:
            for line in f:
                tok = line.split("#", 1)[0].strip()
                if tok:
                    ids.append(tok)
    elif args.sub:
        ids.append(args.sub)
    return ids


def _engine_argv(engine, args, out_path, sub_ids):
    argv = [sys.executable, "-m", engine["module"], "--json-output", out_path]
    if args.config_dir:
        argv += ["--config-dir", os.path.abspath(os.path.expanduser(args.config_dir))]
    if args.strict:
        argv += ["--strict"]
    if args.test:
        argv += ["--test"]
    if engine["day_flag"] and args.days is not None:
        argv += [engine["day_flag"], str(args.days)]
    argv += engine["extra"]
    for sid in sub_ids:
        argv += ["--subscription-id", sid]
    return argv


def _harvest(path):
    """Read an engine's output doc and return its category objects (envelope|category|list)."""
    with open(path, "r", encoding="utf-8") as f:
        obj = json.load(f)
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict):
        if isinstance(obj.get("categories"), list):
            return obj["categories"]
        if "factorKey" in obj:
            return [obj]
    raise RuntimeError(f"unrecognized engine output shape in {path}")


def _run_engine(engine, args, sub_ids, tmpdir):
    out_path = os.path.join(tmpdir, engine["module"].replace(".", "_") + ".json")
    argv = _engine_argv(engine, args, out_path, sub_ids)
    env = os.environ.copy()
    src_abs = os.path.join(ROOT, engine["src"])
    env["PYTHONPATH"] = src_abs + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    _log(f"running {engine['module']} ({engine['factorKey']}) …")
    proc = subprocess.run(argv, stdout=subprocess.PIPE, stderr=None, text=True, env=env)
    if proc.returncode != 0:
        raise RuntimeError(f"{engine['module']} exited with code {proc.returncode}")
    if not os.path.isfile(out_path):
        raise RuntimeError(f"{engine['module']} wrote no JSON ({out_path})")
    cats = _harvest(out_path)
    # Force the authoritative factorKey (master-style normalisation).
    for c in cats:
        if isinstance(c, dict) and c.get("factorKey") != engine["factorKey"]:
            _log(f"WARN: {engine['module']} factorKey={c.get('factorKey')!r}; "
                 f"forcing {engine['factorKey']!r}")
            c["factorKey"] = engine["factorKey"]
    n = sum(len(c.get("recommendations") or []) for c in cats)
    _log(f"{engine['module']} OK — {len(cats)} category(ies), {n} recommendation(s)")
    return cats


def _parse_args(service):
    p = argparse.ArgumentParser(
        description=f"Bridge Saurabh's '{service}' engine(s) into the FinOps master.")
    p.add_argument("--output", default=None, help="Combined envelope JSON path.")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--config-dir", default=None)
    p.add_argument("--sub", default=None)
    p.add_argument("--subs-file", default=None)
    p.add_argument("--strict", action="store_true")
    p.add_argument("--test", action="store_true")
    # accepted for master-compatibility; Saurabh's engines scope by explicit --subscription-id
    p.add_argument("--include-disabled-subs", action="store_true")
    p.add_argument("--run-id", default=None)
    p.add_argument("--mav-name", default="")
    p.add_argument("--mav-id", default="")
    return p.parse_args()


def run_service(service):
    if service not in SERVICES:
        _log(f"ERROR: unknown service '{service}'")
        return 2
    args = _parse_args(service)
    if not os.path.isdir(ROOT):
        _log(f"ERROR: tuner-final not found at {ROOT} (set SAURABH_ROOT)")
        return 1
    sub_ids = _load_sub_ids(args)
    _log(f"service '{service}': {len(SERVICES[service])} engine(s), "
         f"{len(sub_ids) or 'all'} subscription(s)")

    tmpdir = tempfile.mkdtemp(prefix=f"saurabh_{service}_")
    categories = []
    try:
        for engine in SERVICES[service]:
            categories.extend(_run_engine(engine, args, sub_ids, tmpdir))
    except RuntimeError as exc:
        _log(f"FAILED: {exc}")
        return 1

    now = datetime.now(timezone.utc)
    envelope = {
        "runId":       args.run_id or now.strftime("%Y-%m-%d"),
        "mavName":     args.mav_name,
        "mavId":       args.mav_id,
        "generatedAt": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "categories":  categories,
    }
    out = args.output or f"saurabh_{service}_{now.strftime('%Y%m%d_%H%M%S')}.json"
    tmp = f"{out}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(envelope, f, indent=2, ensure_ascii=False)
    os.replace(tmp, out)
    total = sum(len(c.get("recommendations") or []) for c in categories)
    _log(f"wrote {out} — {len(categories)} category(ies), {total} recommendation(s)")
    return 0
