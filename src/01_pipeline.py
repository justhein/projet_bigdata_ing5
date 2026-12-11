"""Step 1 - Pipeline: S3 raw zone -> DuckDB (SQL) -> S3 processed zone (Parquet + CSV).

Reads  s3://<bucket>/<prefix>/raw/...
Writes s3://<bucket>/<prefix>/processed/{quality,clean,final}/...
"""
import json
import time
from pathlib import Path

import duckdb

from common import (BUCKET, PROCESSED, RAW_KEY, REF_KEY, SQL_DIR, WORK_DIR, download, header,
                    upload)

SQL_FILES = ["01_load_raw.sql", "02_quality_checks.sql", "03_clean.sql",
             "04_gutenberg_richter.sql", "05_energy_by_region.sql"]
OUTPUTS = {  # table -> processed sub-folder
    "quality_report": "quality",
    "clean": "clean",
    "gr_fmd": "final",
    "b_value": "final",
    "energy_by_region": "final",
}


def main():
    header("01_pipeline (DuckDB)")
    timings = {}
    t0 = time.perf_counter()

    raw_csv = download(RAW_KEY, WORK_DIR / "raw" / Path(RAW_KEY).name)
    aliases_csv = download(REF_KEY, WORK_DIR / "raw" / "region_aliases.csv")
    timings["s3_download"] = time.perf_counter() - t0

    con = duckdb.connect()
    print(f"DuckDB {duckdb.__version__}")
    for f in SQL_FILES:
        t = time.perf_counter()
        sql = (SQL_DIR / f).read_text()
        sql = sql.replace("__RAW_CSV__", raw_csv.as_posix()).replace("__ALIASES_CSV__", aliases_csv.as_posix())
        con.execute(sql)
        timings[f] = time.perf_counter() - t
        print(f"  ran {f:<28} {timings[f]:.3f} s")

    out_dir = WORK_DIR / "processed"
    t = time.perf_counter()
    for table, sub in OUTPUTS.items():
        (out_dir / sub).mkdir(parents=True, exist_ok=True)
        for ext, opts in (("parquet", "(FORMAT parquet, COMPRESSION zstd)"), ("csv", "(FORMAT csv, HEADER)")):
            if table == "clean" and ext == "csv":
                continue
            local = out_dir / sub / f"{table}.{ext}"
            con.execute(f"COPY {table} TO '{local.as_posix()}' {opts}")
            upload(local, f"{PROCESSED}/{sub}/{local.name}")
    timings["export_and_s3_upload"] = time.perf_counter() - t

    q = lambda s: con.sql(s).fetchall()
    n_raw, n_clean = q("SELECT (SELECT count(*) FROM raw), (SELECT count(*) FROM clean)")[0]
    b_sel = q("""SELECT scope, mc, n, round(b_value, 3), round(b_sigma, 3), round(a_value, 2)
                 FROM b_value WHERE is_selected_mc ORDER BY scope""")
    top = q("""SELECT region, n_events, max_mag, round(energy_share_pct, 1), rank_energy
               FROM energy_by_region WHERE scope = '2023-2024' AND rank_energy <= 10 ORDER BY rank_energy""")
    top_year = q("""SELECT scope, region, round(energy_share_pct, 1), max_mag, max_event_place
                    FROM energy_by_region WHERE scope IN ('2023', '2024') AND rank_energy <= 3
                    ORDER BY scope, rank_energy""")
    counts = q("""SELECT year, count(*), count(*) FILTER (WHERE mag_raw >= 5), count(*) FILTER (WHERE mag_raw >= 6),
                         count(*) FILTER (WHERE mag_raw >= 7), round(sum(energy_j), 0)
                  FROM clean GROUP BY year ORDER BY year""")
    timings["total"] = time.perf_counter() - t0

    summary = {
        "bucket": BUCKET, "raw_key": RAW_KEY, "rows_raw": n_raw, "rows_clean": n_clean,
        "counts_by_year": [dict(zip(["year", "n_m4_5", "n_m5", "n_m6", "n_m7", "energy_j"], r)) for r in counts],
        "b_value_selected_mc": [dict(zip(["scope", "mc", "n", "b", "b_sigma", "a"], r)) for r in b_sel],
        "top10_energy_2023_2024": [dict(zip(["region", "n_events", "max_mag", "energy_share_pct", "rank"], r)) for r in top],
        "top3_energy_by_year": [dict(zip(["year", "region", "energy_share_pct", "max_mag", "max_event_place"], r)) for r in top_year],
        "duckdb_version": duckdb.__version__,
        "timings_s": {k: round(v, 3) for k, v in timings.items()},
    }
    local = out_dir / "final" / "summary.json"
    local.write_text(json.dumps(summary, indent=2, default=str))
    upload(local, f"{PROCESSED}/final/summary.json")

    print("\n--- Data quality report ---")
    print(con.sql("SELECT check_id, rows_affected, issue, action FROM quality_report"))
    print(f"rows raw = {n_raw:,}  ->  rows clean = {n_clean:,}")
    print("\n--- b-value (Aki-Utsu MLE) at the selected Mc ---")
    print(con.sql("SELECT * FROM b_value WHERE is_selected_mc ORDER BY scope"))
    print("\n--- Top 10 regions by seismic energy released (2023-2024) ---")
    print(con.sql("""SELECT rank_energy, region, n_events, max_mag, round(energy_share_pct, 2) AS energy_pct,
                            max_event_place FROM energy_by_region WHERE scope = '2023-2024' AND rank_energy <= 10"""))
    print("timings (s):", summary["timings_s"])
    print("PIPELINE OK")


if __name__ == "__main__":
    main()
