#!/usr/bin/env python3
"""
azuretuner/bridge.py

Adapter that lets the master `finops_recommendations.py` treat co-worker 1's
`azure-tuner` engines (flat scripts) as ordinary services.

Each azure-tuner engine emits a BARE category `{factorKey, recommendations, metadata}`
via `--category-json-output`, authenticates with the az CLI honouring AZURE_CONFIG_DIR,
and includes `metadata.strict` + `metadata.failedSubscriptions`.

This bridge:
  * accepts the master's flag contract (--output/--days/--config-dir/--sub/--subs-file/
    --strict/--test/--include-disabled-subs),
  * sets AZURE_CONFIG_DIR from --config-dir (blob's engine has no --config-dir flag),
  * rewrites our subs-file into a COMMENT-STRIPPED bare-ID file (their --subs-file parser
    does not strip trailing '# ...' comments),
  * runs each engine as a flat script and harvests its bare category,
  * writes ONE combined envelope to --output.

No Python deps required for the JSON path: engines use the az CLI, and openpyxl is
optional (Excel is skipped under --category-json-output).
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.environ.get("AZURETUNER_ROOT") or os.path.join(os.path.dirname(HERE), "azure-tuner")


def _engine(script, factor_key, day_flag="--days"):
    return {"script": script, "factorKey": factor_key, "day_flag": day_flag}


SERVICES = {
    "functions": [
        _engine("Azure Functions/idle_functions.py",          "cleaner_functions_compute"),
        _engine("Azure Functions/overprovisioned_functions.py", "overprovisioned_functions_compute"),
    ],
    "blob": [
        _engine("Azure Blob Storage/overprovisioned_blob_storage.py", "overprovisioned_blob_storage"),
    ],
    "files": [
        _engine("Azure Files/idle_fileshares.py",           "cleaner_fileshares_storage"),
        _engine("Azure Files/overprovisioned_fileshares.py", "overprovisioned_fileshares_storage"),
    ],
    "containerregistry": [
        _engine("Azure Container Registry/idle_container_registries.py", "cleaner_container_registry"),
    ],
}


def _log(msg):
    print(f"[at-bridge] {msg}", flush=True, file=sys.stderr)


def _clean_subs_file(args, tmpdir):
    """Rewrite our --subs-file (or --sub) into a bare-ID file the engines can parse.
    Returns (path or None). Their parser does NOT strip trailing '# comments'."""
    ids = []
    if args.subs_file:
        with open(os.path.expanduser(args.subs_file), "r", encoding="utf-8") as f:
            for line in f:
                tok = line.split("#", 1)[0].strip()
                if tok:
                    ids.append(tok)
    elif args.sub:
        ids.append(args.sub.strip())
    if not ids:
        return None
    path = os.path.join(tmpdir, "subs_clean.txt")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(ids) + "\n")
    return path


def _engine_argv(engine, args, out_path, subs_path):
    argv = [sys.executable, os.path.join(ROOT, engine["script"]),
            "--category-json-output", out_path]
    if subs_path:
        argv += ["--subs-file", subs_path]
    if args.strict:
        argv += ["--strict"]
    if args.test:
        argv += ["--test"]
    if engine["day_flag"] and args.days is not None:
        argv += [engine["day_flag"], str(args.days)]
    return argv


def _harvest(path):
    with open(path, "r", encoding="utf-8") as f:
        obj = json.load(f)
    if isinstance(obj, dict) and "factorKey" in obj and "recommendations" in obj:
        return [obj]                                   # bare category (expected)
    if isinstance(obj, dict) and isinstance(obj.get("categories"), list):
        return obj["categories"]                       # envelope fallback
    if isinstance(obj, list):
        return obj
    raise RuntimeError(f"unrecognized engine output shape in {path}")


def _run_engine(engine, args, subs_path, tmpdir):
    out_path = os.path.join(tmpdir, os.path.basename(engine["script"]).replace(".py", "") + ".json")
    argv = _engine_argv(engine, args, out_path, subs_path)
    env = os.environ.copy()
    if args.config_dir:
        env["AZURE_CONFIG_DIR"] = os.path.abspath(os.path.expanduser(args.config_dir))
    _log(f"running {os.path.basename(engine['script'])} ({engine['factorKey']}) …")
    proc = subprocess.run(argv, stdout=subprocess.PIPE, stderr=None, text=True, env=env)
    if proc.returncode != 0:
        raise RuntimeError(f"{engine['script']} exited with code {proc.returncode}")
    if not os.path.isfile(out_path):
        raise RuntimeError(f"{engine['script']} wrote no category JSON ({out_path})")
    cats = _harvest(out_path)
    for c in cats:
        if isinstance(c, dict) and c.get("factorKey") != engine["factorKey"]:
            _log(f"WARN: {engine['script']} factorKey={c.get('factorKey')!r}; forcing {engine['factorKey']!r}")
            c["factorKey"] = engine["factorKey"]
    n = sum(len(c.get("recommendations") or []) for c in cats)
    _log(f"{os.path.basename(engine['script'])} OK — {len(cats)} category(ies), {n} recommendation(s)")
    return cats


def _parse_args(service):
    p = argparse.ArgumentParser(description=f"Bridge azure-tuner '{service}' engine(s).")
    p.add_argument("--output", default=None)
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--config-dir", default=None)
    p.add_argument("--sub", default=None)
    p.add_argument("--subs-file", default=None)
    p.add_argument("--strict", action="store_true")
    p.add_argument("--test", action="store_true")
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
        _log(f"ERROR: azure-tuner not found at {ROOT} (set AZURETUNER_ROOT)")
        return 1

    tmpdir = tempfile.mkdtemp(prefix=f"at_{service}_")
    subs_path = _clean_subs_file(args, tmpdir)
    _log(f"service '{service}': {len(SERVICES[service])} engine(s), "
         f"{'subs-file' if subs_path else 'all subs'}")
    categories = []
    try:
        for engine in SERVICES[service]:
            categories.extend(_run_engine(engine, args, subs_path, tmpdir))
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
    out = args.output or f"azuretuner_{service}_{now.strftime('%Y%m%d_%H%M%S')}.json"
    tmp = f"{out}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(envelope, f, indent=2, ensure_ascii=False)
    os.replace(tmp, out)
    total = sum(len(c.get("recommendations") or []) for c in categories)
    _log(f"wrote {out} — {len(categories)} category(ies), {total} recommendation(s)")
    return 0
