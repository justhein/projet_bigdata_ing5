"""Step 2 - Independent verification of the results.

Independent from the pipeline: different engine (pandas/numpy instead of DuckDB SQL), code written
separately, and an external source of truth (official USGS count API + event API).
  V1  raw object integrity (sha256 of the S3 object == metadata written at ingestion)
  V2  yearly counts per magnitude threshold == official USGS count API
  V3  b-value recomputed from the RAW file with numpy == pipeline final dataset
  V4  energy released per year recomputed from the RAW file == pipeline final dataset
  V5  largest event of the catalogue checked against the USGS event API
Exit code 1 if any check fails.
"""
import hashlib
import io
import json
import ssl
import sys
import urllib.request
from decimal import ROUND_HALF_UP, Decimal

import numpy as np
import pandas as pd

from common import (BUCKET, END, MIN_MAG, PROCESSED, RAW_KEY, RAW_META_KEY, START, USGS_API, WORK_DIR,
                    header, s3_client, upload)

results = []


def check(cid, label, expected, observed, ok):
    results.append({"check": cid, "label": label, "expected": expected, "observed": observed,
                    "status": "PASS" if ok else "FAIL"})
    print(f"[{'PASS' if ok else 'FAIL'}] {cid} {label}: expected={expected} observed={observed}", flush=True)


def s3_bytes(key):
    return s3_client().get_object(Bucket=BUCKET, Key=key)["Body"].read()


def usgs(path, **params):
    url = f"{USGS_API}/{path}?" + "&".join(f"{k}={v}" for k, v in params.items())
    try:
        import certifi
        ctx = ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
    with urllib.request.urlopen(url, timeout=60, context=ctx) as r:
        return r.read().decode()


def half_up(x):
    return float(Decimal(str(x)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


def main():
    header("02_verify (pandas + USGS API, independent from DuckDB)")

    raw_bytes = s3_bytes(RAW_KEY)
    meta = json.loads(s3_bytes(RAW_META_KEY))
    sha = hashlib.sha256(raw_bytes).hexdigest()
    check("V1", "sha256 of S3 raw object", meta["sha256"][:16], sha[:16], sha == meta["sha256"])

    raw = pd.read_csv(io.BytesIO(raw_bytes))
    raw["time"] = pd.to_datetime(raw["time"], utc=True, format="ISO8601")
    eq = raw[raw["type"] == "earthquake"].copy()
    eq["year"] = eq["time"].dt.year
    clean = pd.read_parquet(io.BytesIO(s3_bytes(f"{PROCESSED}/clean/clean.parquet")))

    # V2 - external source of truth
    for year in (2023, 2024):
        for thr in (MIN_MAG, 5.0, 6.0, 7.0):
            api = int(usgs("count", starttime=f"{year}-01-01", endtime=f"{year + 1}-01-01",
                           minmagnitude=thr, eventtype="earthquake"))
            ours = int(((clean["year"] == year) & (clean["mag_raw"] >= thr)).sum())
            check("V2", f"USGS API count {year} M>={thr}", api, ours, api == ours)

    # V3 - b-value recomputed with numpy from the raw file
    b_tbl = pd.read_parquet(io.BytesIO(s3_bytes(f"{PROCESSED}/final/b_value.parquet")))
    eq["mag01"] = eq["mag"].map(half_up)
    for scope, sub in (("2023", eq[eq.year == 2023]), ("2024", eq[eq.year == 2024]), ("2023-2024", eq)):
        mc = float(b_tbl[(b_tbl.scope == scope) & b_tbl.is_selected_mc]["mc"].iloc[0])
        m = sub.loc[sub["mag01"] >= mc - 1e-9, "mag01"].to_numpy()
        b_np = np.log10(np.e) / (m.mean() - (mc - 0.05))
        b_pipe = float(b_tbl[(b_tbl.scope == scope) & b_tbl.is_selected_mc]["b_value"].iloc[0])
        check("V3", f"b-value {scope} (Mc={mc}, n={len(m)})", round(b_np, 6), round(b_pipe, 6),
              abs(b_np - b_pipe) < 1e-9)

    # V4 - energy per year
    en = pd.read_parquet(io.BytesIO(s3_bytes(f"{PROCESSED}/final/energy_by_region.parquet")))
    for year in (2023, 2024):
        e_np = float((10 ** (1.5 * eq.loc[eq.year == year, "mag"] + 4.8)).sum())
        e_pipe = float(en.loc[en.scope == str(year), "energy_j"].sum())
        check("V4", f"total energy {year} (J)", f"{e_np:.6e}", f"{e_pipe:.6e}", abs(e_np / e_pipe - 1) < 1e-9)

    # V5 - largest event vs USGS event API
    top = clean.loc[clean["mag_raw"].idxmax()]
    ev = json.loads(usgs("query", eventid=top["event_id"], format="geojson"))["properties"]
    check("V5", f"largest event {top['event_id']} magnitude", ev["mag"], float(top["mag_raw"]),
          abs(ev["mag"] - top["mag_raw"]) < 1e-9)
    print(f"       -> {ev['place']} | {pd.to_datetime(ev['time'], unit='ms', utc=True)} | {ev['url']}")

    n_fail = sum(r["status"] == "FAIL" for r in results)
    report = {"period": f"{START} -> {END}", "checks": results, "n_checks": len(results), "n_fail": n_fail}
    local = WORK_DIR / "processed" / "verification" / "verification_report.json"
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_text(json.dumps(report, indent=2))
    upload(local, f"{PROCESSED}/verification/verification_report.json")
    print(f"\nVERIFICATION {'OK' if n_fail == 0 else 'FAILED'}: {len(results) - n_fail}/{len(results)} checks passed")
    sys.exit(1 if n_fail else 0)


if __name__ == "__main__":
    main()
