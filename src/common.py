"""Shared configuration, S3 helpers and execution header for every pipeline step.

Can also be used as a tiny CLI (fallback when `mc` is not available):
    python src/common.py upload <local_file> <s3_key>
    python src/common.py download <s3_key> <local_file>
    python src/common.py ls [prefix]
"""
import datetime as dt
import os
import platform
import socket
import sys
from pathlib import Path

import boto3
from botocore.config import Config

SRC_DIR = Path(__file__).resolve().parent
SQL_DIR = Path(os.environ.get("SQL_DIR", SRC_DIR / "sql"))
REF_DIR = Path(os.environ.get("REF_DIR", SRC_DIR / "reference"))
WORK_DIR = Path(os.environ.get("WORK_DIR", SRC_DIR.parent / "work"))

BUCKET = os.environ.get("S3_BUCKET", "user-j-real-ece")
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project").strip("/")
RAW_KEY = f"{PREFIX}/raw/usgs_earthquakes_2023-2024_M4.5.csv"
RAW_META_KEY = f"{PREFIX}/raw/usgs_earthquakes_2023-2024_M4.5.metadata.json"
REF_KEY = f"{PREFIX}/raw/reference/region_aliases.csv"
PROCESSED = f"{PREFIX}/processed"

# Source query (fixed so that the raw extract is reproducible)
USGS_API = "https://earthquake.usgs.gov/fdsnws/event/1"
START, END, MIN_MAG = "2023-01-01", "2025-01-01", 4.5


def s3_endpoint() -> str:
    url = os.environ.get("S3_ENDPOINT_URL") or os.environ.get("AWS_S3_ENDPOINT") \
        or "s3.seaweedfs.adm.adaltas.cloud"
    return url if url.startswith("http") else f"https://{url}"


def s3_client():
    # Onyxia injects AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN.
    # Path-style + "when_required" checksums keep boto3 compatible with SeaweedFS.
    return boto3.client(
        "s3",
        endpoint_url=s3_endpoint(),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def upload(local, key):
    s3_client().upload_file(str(local), BUCKET, key)
    print(f"  uploaded {local} -> s3://{BUCKET}/{key} ({Path(local).stat().st_size:,} B)")


def download(key, local):
    Path(local).parent.mkdir(parents=True, exist_ok=True)
    s3_client().download_file(BUCKET, key, str(local))
    print(f"  downloaded s3://{BUCKET}/{key} -> {local} ({Path(local).stat().st_size:,} B)")
    return Path(local)


def list_keys(prefix=PREFIX):
    paginator = s3_client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj["Key"], obj["Size"], obj["LastModified"]


def namespace() -> str:
    sa = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
    if sa.exists():
        return sa.read_text().strip()
    return os.environ.get("KUBERNETES_NAMESPACE", "n/a (not running in Kubernetes)")


def header(step: str):
    """Print an execution header (namespace, pod, date) used as proof of execution."""
    now = dt.datetime.now(dt.timezone.utc).astimezone()
    print("=" * 78)
    print(f"STEP        : {step}")
    print(f"DATE        : {now:%Y-%m-%d %H:%M:%S %Z} (UTC {dt.datetime.now(dt.timezone.utc):%H:%M:%S})")
    print(f"NAMESPACE   : {namespace()}")
    print(f"HOST / POD  : {socket.gethostname()}")
    print(f"PYTHON      : {platform.python_version()}  ({sys.executable})")
    print(f"S3 ENDPOINT : {s3_endpoint()}   BUCKET: {BUCKET}   PREFIX: {PREFIX}/")
    print("=" * 78, flush=True)


if __name__ == "__main__":
    cmd, *args = sys.argv[1:] or ["ls"]
    if cmd == "upload":
        upload(args[0], args[1])
    elif cmd == "download":
        download(args[0], args[1])
    elif cmd == "ls":
        for k, size, ts in list_keys(args[0] if args else PREFIX):
            print(f"{ts:%Y-%m-%d %H:%M:%S}  {size:>12,}  s3://{BUCKET}/{k}")
    else:
        sys.exit(f"unknown command {cmd}")
