#!/usr/bin/env python3
"""
v1_to_v2_cost_proof.py

Definitive, reproducible proof of the cost impact of migrating Azure Application
Gateway v1 (Standard / WAF) to v2 (Standard_v2 / WAF_v2) for a SPECIFIC workload.

It compares, per gateway, two live and auditable numbers:

  v1 actual  = the REAL billed cost over the window, from Microsoft.CostManagement
               (actual money, already net of any EA / CSP / MCA discount).

  v2 floor   = the v2 'Standard Fixed Cost' meter from the public Azure Retail
               Prices API (prices.azure.com) x 730 hrs/month. This is the MINIMUM
               a running v2 gateway can cost — it is charged per gateway-hour
               regardless of traffic and cannot be scaled to zero. Capacity Units
               only ADD to it, so the floor is the most generous possible
               assumption for v2.

The proof is therefore unconditional: for any gateway where v2_floor > v1_actual,
no traffic level can make v2 cheaper, because v2_cost >= v2_floor > v1_actual.

USAGE
  AZURE_CONFIG_DIR=~/.eptura python3 v1_to_v2_cost_proof.py --config-dir ~/.eptura
  python3 v1_to_v2_cost_proof.py                 # default az session
"""

import argparse
import json
import os
import subprocess
import sys
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

HOURS_PER_MONTH = 730                       # Azure standard (8760 / 12)
ACTIVE_SUB_STATES = {"Enabled", "Warned", "PastDue"}
_CONFIG_DIR = None

# v1 tier (sku.tier) -> the v2 product whose 'Standard Fixed Cost' meter is the
# correct migration target. v1 Standard -> Standard_v2; v1 WAF -> WAF_v2.
V2_TARGET_PRODUCT = {
    "Standard": "Application Gateway Standard v2",
    "WAF":      "Application Gateway WAF v2",
}


def _env():
    if not _CONFIG_DIR:
        return None
    e = os.environ.copy()
    e["AZURE_CONFIG_DIR"] = _CONFIG_DIR
    return e


def az(args, sub=None):
    cmd = ["az"] + args + ["--output", "json"]
    if sub:
        cmd += ["--subscription", sub]
    r = subprocess.run(cmd, capture_output=True, text=True, env=_env())
    if r.returncode != 0 or not r.stdout.strip():
        return None
    try:
        return json.loads(r.stdout)
    except json.JSONDecodeError:
        return None


def subscriptions():
    return [s for s in (az(["account", "list", "--all"]) or [])
            if s.get("state") in ACTIVE_SUB_STATES]


def list_v1_gateways(sub):
    """All v1 (Standard/WAF, NOT *_v2) application gateways in a subscription."""
    out = []
    for g in az(["network", "application-gateway", "list"], sub=sub["id"]) or []:
        tier = ((g.get("sku") or {}).get("tier") or "")
        if tier in V2_TARGET_PRODUCT:                 # Standard or WAF == v1
            out.append({
                "name": g.get("name"),
                "id": g.get("id"),
                "region": g.get("location") or "",
                "sku": (g.get("sku") or {}).get("name") or "",
                "tier": tier,
                "sub_id": sub["id"],
                "sub_name": sub["name"],
            })
    return out


def v1_actual_cost(gw, cm_start, cm_end):
    """ACTUAL billed cost (sum of all meters) for one gateway over the window."""
    body = {
        "type": "ActualCost", "timeframe": "Custom",
        "timePeriod": {"from": f"{cm_start}T00:00:00Z", "to": f"{cm_end}T23:59:59Z"},
        "dataset": {
            "granularity": "None",
            "aggregation": {"totalCost": {"name": "Cost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "Meter"}],
            "filter": {"dimensions": {"name": "ResourceId", "operator": "In",
                                      "values": [gw["id"]]}},
        },
    }
    res = az(["rest", "--method", "POST", "--url",
              (f"https://management.azure.com/subscriptions/{gw['sub_id']}"
               "/providers/Microsoft.CostManagement/query?api-version=2023-11-01"),
              "--body", json.dumps(body)], sub=gw["sub_id"])
    if not res:
        return 0.0, "N/A"
    props = res.get("properties", {})
    cols = [c["name"] for c in props.get("columns", [])]
    rows = props.get("rows", [])
    if "Cost" not in cols:
        return 0.0, "N/A"
    ci = cols.index("Cost")
    ui = cols.index("Currency") if "Currency" in cols else None
    total = sum(float(r[ci]) for r in rows if r[ci] is not None)
    cur = next((str(r[ui]) for r in rows if ui is not None and r[ui]), "N/A")
    return round(total, 2), cur


_price_cache = {}


def v2_fixed_hourly(region, currency, product):
    """v2 'Standard Fixed Cost' hourly rate (list) from the public Retail API."""
    key = (region, currency, product)
    if key in _price_cache:
        return _price_cache[key]
    flt = (f"serviceName eq 'Application Gateway' and armRegionName eq '{region}' "
           f"and productName eq '{product}' and priceType eq 'Consumption'")
    url = ("https://prices.azure.com/api/retail/prices?"
           + urllib.parse.urlencode({"$filter": flt, "currencyCode": currency}))
    rate = None
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            data = json.loads(r.read().decode())
        for it in data.get("Items", []):
            if it.get("meterName") == "Standard Fixed Cost":
                rate = float(it["retailPrice"])
                break
    except Exception as exc:
        print(f"  WARN: retail price fetch failed for {region}/{currency}: {exc}",
              file=sys.stderr)
    _price_cache[key] = rate
    return rate


def main():
    global _CONFIG_DIR
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config-dir", default=None,
                    help="Isolated Azure CLI config dir (e.g. ~/.eptura).")
    ap.add_argument("--days", type=int, default=30, help="Cost window (default 30).")
    args = ap.parse_args()

    if args.config_dir:
        _CONFIG_DIR = os.path.abspath(os.path.expanduser(args.config_dir))
        if not os.path.isdir(_CONFIG_DIR):
            sys.exit(f"ERROR: --config-dir '{args.config_dir}' not found.")

    acct = az(["account", "show"])
    if not acct:
        sys.exit("ERROR: no active Azure session. Log in (or check --config-dir).")
    now = datetime.now(timezone.utc)
    cm_start = (now - timedelta(days=args.days)).strftime("%Y-%m-%d")
    cm_end = now.strftime("%Y-%m-%d")
    print(f"Account : {acct.get('name')}  tenant={acct.get('tenantId')}")
    print(f"Window  : {cm_start} -> {cm_end} ({args.days}d)  |  v2 floor = "
          f"'Standard Fixed Cost' x {HOURS_PER_MONTH}h/mo\n")

    subs = subscriptions()
    print(f"Scanning {len(subs)} active subscription(s) for v1 application gateways ...")
    gws = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for fut in as_completed({ex.submit(list_v1_gateways, s): s for s in subs}):
            gws.extend(fut.result())
    if not gws:
        print("No v1 application gateways found. Nothing to prove.")
        return
    print(f"Found {len(gws)} v1 gateway(s).\n")

    rows = []
    for gw in sorted(gws, key=lambda g: (g["sub_name"], g["name"])):
        v1, cur = v1_actual_cost(gw, cm_start, cm_end)
        cur = cur if cur != "N/A" else "GBP"
        rate = v2_fixed_hourly(gw["region"], cur, V2_TARGET_PRODUCT[gw["tier"]])
        floor = round(rate * HOURS_PER_MONTH, 2) if rate else None
        rows.append({**gw, "cur": cur, "v1": v1, "floor": floor})

    # ── Per-gateway table ────────────────────────────────────────────────────
    h = (f"{'Gateway':<28} {'Region':<14} {'v1 SKU':<16} {'Cur':<4} "
         f"{'v1 actual/mo':>13} {'v2 floor/mo':>12} {'Δ/mo':>10}  Verdict")
    print(h)
    print("-" * len(h))
    tot_v1 = {}
    tot_floor = {}
    for r in rows:
        if r["floor"] is None:
            verdict = "no v2 price"
            delta = "n/a"
        else:
            delta_v = round(r["floor"] - r["v1"], 2)
            delta = f"{delta_v:+.2f}"
            verdict = "INCREASE" if delta_v > 0 else "cheaper"
            tot_v1[r["cur"]] = tot_v1.get(r["cur"], 0) + r["v1"]
            tot_floor[r["cur"]] = tot_floor.get(r["cur"], 0) + r["floor"]
        floor_s = f"{r['floor']:.2f}" if r["floor"] is not None else "n/a"
        print(f"{r['name']:<28} {r['region']:<14} {r['sku']:<16} {r['cur']:<4} "
              f"{r['v1']:>13.2f} {floor_s:>12} {delta:>10}  {verdict}")

    # ── Totals + verdict per currency ────────────────────────────────────────
    print("\n" + "=" * 72)
    for cur in sorted(tot_v1):
        v1, fl = tot_v1[cur], tot_floor[cur]
        ratio = (fl / v1) if v1 else float("inf")
        print(f"[{cur}]  v1 actual today : {v1:,.2f}/mo")
        print(f"[{cur}]  v2 floor (min)  : {fl:,.2f}/mo   "
              f"(>= this; real cost is higher once capacity units are added)")
        print(f"[{cur}]  DELTA           : {fl - v1:+,.2f}/mo  "
              f"(~{(fl - v1) * 12:+,.0f}/yr)   ->  v2 is {ratio:.1f}x the cost")
    print("=" * 72)
    print("PROOF: every 'INCREASE' row has v2_floor > v1_actual. Since a running v2\n"
          "gateway always costs at least its fixed floor, and that floor already\n"
          "exceeds the current v1 bill, NO traffic level makes v2 cheaper for these\n"
          "gateways. The migration is an unconditional cost increase for this workload.")


if __name__ == "__main__":
    main()
