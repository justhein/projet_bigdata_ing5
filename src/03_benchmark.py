"""Step 3 - Measurements used to justify the technical choices (run on the Onyxia pod).

  B1 storage format : CSV vs Parquet (zstd) - size on disk
  B2 engine         : DuckDB vs pandas (vs Spark local if pyspark is installed) on the same workload,
                      on the real data (x1) and on a synthetic x100 replication (scenario "100x larger")
Each measure runs in a fresh subprocess (wall time + peak RSS), median of --repeats runs.

Usage: python src/03_benchmark.py [--scales 1,100] [--repeats 3]
"""
import argparse
import json
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path

from common import PROCESSED, RAW_KEY, WORK_DIR, download, header, upload

MC = 4.7


def workload_duckdb(path):
    import duckdb
    src = f"read_parquet('{path}')" if path.endswith(".parquet") else f"read_csv('{path}', header=true)"
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"""CREATE TABLE e AS SELECT year(time) AS year, mag, split_part(place, ', ', -1) AS region,
                    power(10, 1.5 * mag + 4.8) AS energy_j FROM {src} WHERE type = 'earthquake'""")
    agg = con.execute("""SELECT region, year, count(*), max(mag), sum(energy_j) FROM e GROUP BY ALL""").fetchall()
    m = con.execute(f"SELECT avg(round(mag, 1)) FROM e WHERE round(mag, 1) >= {MC}").fetchone()[0]
    return len(agg), 0.4342944819 / (m - (MC - 0.05))


def workload_pandas(path):
    import numpy as np
    import pandas as pd
    cols = ["time", "mag", "place", "type"]
    df = pd.read_parquet(path, columns=cols) if path.endswith(".parquet") else pd.read_csv(path, usecols=cols)
    df = df[df["type"] == "earthquake"]
    df = df.assign(year=pd.to_datetime(df["time"], utc=True, format="ISO8601").dt.year,
                   region=df["place"].str.rsplit(", ", n=1).str[-1],
                   energy_j=10 ** (1.5 * df["mag"] + 4.8))
    agg = df.groupby(["region", "year"]).agg(n=("mag", "size"), max_mag=("mag", "max"), e=("energy_j", "sum"))
    m = np.round(df["mag"].to_numpy(), 1)
    m = m[m >= MC]
    return len(agg), 0.4342944819 / (m.mean() - (MC - 0.05))


def workload_spark(path):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.master("local[*]").appName("bench")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    df = spark.read.parquet(path) if path.endswith(".parquet") else spark.read.csv(path, header=True, inferSchema=True)
    e = (df.where(F.col("type") == "earthquake")
           .select(F.year("time").alias("year"), "mag",
                   F.element_at(F.split("place", ", "), -1).alias("region"),
                   F.pow(F.lit(10.0), 1.5 * F.col("mag") + 4.8).alias("energy_j")).cache())
    n = e.groupBy("region", "year").agg(F.count("*"), F.max("mag"), F.sum("energy_j")).count()
    m = e.select(F.round("mag", 1).alias("m")).where(F.col("m") >= MC).agg(F.avg("m")).first()[0]
    spark.stop()
    return n, 0.4342944819 / (m - (MC - 0.05))


def worker(engine, path):
    t = time.perf_counter()
    n_groups, b = globals()[f"workload_{engine}"](path)
    elapsed = time.perf_counter() - t
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_mb = rss / 1024 / 1024 if sys.platform == "darwin" else rss / 1024
    if engine == "spark":
        rss_mb = None  # the JVM is a separate process: Python RSS would be misleading
    print(json.dumps({"seconds": elapsed, "peak_rss_mb": rss_mb, "n_groups": n_groups, "b": b}))


def measure(engine, path, repeats):
    runs = []
    for _ in range(repeats):
        out = subprocess.run([sys.executable, __file__, "--worker", engine, str(path)],
                             capture_output=True, text=True)
        if out.returncode != 0:
            return {"error": out.stderr.strip().splitlines()[-1] if out.stderr else "failed"}
        runs.append(json.loads(out.stdout.strip().splitlines()[-1]))
    return {"seconds": statistics.median(r["seconds"] for r in runs),
            "peak_rss_mb": None if runs[0]["peak_rss_mb"] is None
            else statistics.median(r["peak_rss_mb"] for r in runs),
            "n_groups": runs[0]["n_groups"], "b": round(runs[0]["b"], 4)}


def build_inputs(raw_csv, scale):
    import duckdb
    d = WORK_DIR / "bench"
    d.mkdir(parents=True, exist_ok=True)
    csv = d / f"raw_x{scale}.csv"
    if scale == 1:
        csv = raw_csv
    elif not csv.exists():
        head, *body = raw_csv.read_text().splitlines(keepends=True)
        with open(csv, "w") as f:
            f.write(head)
            for _ in range(scale):
                f.writelines(body)
    pq = d / f"raw_x{scale}.parquet"
    if not pq.exists():
        duckdb.execute(f"COPY (SELECT * FROM read_csv('{csv}', header=true)) TO '{pq}' (FORMAT parquet, COMPRESSION zstd)")
    return csv, pq


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scales", default="1,100")
    ap.add_argument("--repeats", type=int, default=3)
    args = ap.parse_args()
    header("03_benchmark (format + engine, x1 and x100)")

    try:
        import pyspark  # noqa: F401
        engines = ["duckdb", "pandas", "spark"]
    except ImportError:
        engines = ["duckdb", "pandas"]
        print("pyspark not installed -> Spark measured only in the vscode-pyspark service (optional)")

    raw_csv = download(RAW_KEY, WORK_DIR / "raw" / Path(RAW_KEY).name)
    rows = []
    for scale in [int(s) for s in args.scales.split(",")]:
        csv, pq = build_inputs(raw_csv, scale)
        for fmt, path in (("csv", csv), ("parquet", pq)):
            size_mb = path.stat().st_size / 1e6
            for engine in engines:
                r = measure(engine, path, args.repeats)
                row = {"scale": scale, "format": fmt, "size_mb": round(size_mb, 2), "engine": engine, **r}
                rows.append(row)
                print(json.dumps(row), flush=True)

    out = WORK_DIR / "processed" / "benchmarks"
    out.mkdir(parents=True, exist_ok=True)
    import pandas as pd
    df = pd.DataFrame(rows)
    df.to_csv(out / "benchmarks.csv", index=False)
    upload(out / "benchmarks.csv", f"{PROCESSED}/benchmarks/benchmarks.csv")
    print("\n" + df.to_string(index=False))
    print("BENCHMARK OK")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(sys.argv[2], sys.argv[3])
    else:
        main()
