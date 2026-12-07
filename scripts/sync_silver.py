"""Sync silver Parquet from Cloudflare R2 to local storage (gold layer dev data)."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = REPO_ROOT / ".env"
LOCAL_DIR = REPO_ROOT / "storage" / "silver_r2"
PREFIX = "silver/"

_REQUIRED = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")


def load_env() -> dict[str, str]:
    """Parse .env from the repo root (no python-dotenv dependency)."""
    env: dict[str, str] = {}
    if ENV_PATH.exists():
        for line in ENV_PATH.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                env[key.strip()] = value.strip()
    return env


def r2_client(env: dict[str, str]) -> Any:
    """Build an S3 client for R2, requiring the R2 env vars from .env."""
    import boto3

    missing = [k for k in _REQUIRED if not env.get(k)]
    if missing:
        raise SystemExit(f"error: missing .env keys: {', '.join(missing)}")
    return boto3.client(
        "s3",
        endpoint_url=f"https://{env['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=env["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=env["R2_SECRET_ACCESS_KEY"],
    )


def list_objects(client: Any, bucket: str) -> list[tuple[str, int]]:
    """List all silver/ object keys with sizes."""
    keys: list[tuple[str, int]] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=PREFIX):
        for obj in page.get("Contents", []):
            keys.append((obj["Key"], obj["Size"]))
    return keys


def run(download: bool, workers: int) -> None:
    """List silver objects (dry-run) or download them idempotently in parallel."""
    env = load_env()
    client = r2_client(env)
    bucket = env["R2_BUCKET"]
    objects = list_objects(client, bucket)
    total_mb = sum(size for _, size in objects) / 1_048_576
    print(f"{bucket}/{PREFIX}: {len(objects)} files, {total_mb:.1f} MB")

    if not download:
        print("dry-run only — re-run with --download to sync")
        return

    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    pending: list[tuple[str, Path, int]] = []
    skipped = 0
    for key, size in objects:
        dest = LOCAL_DIR / key.removeprefix(PREFIX)
        if dest.exists() and dest.stat().st_size == size:  # idempotent skip
            skipped += 1
            continue
        pending.append((key, dest, size))
    print(f"to fetch: {len(pending)} (skipped {skipped} already local)")

    def fetch(item: tuple[str, Path, int]) -> None:
        key, dest, _size = item
        dest.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, key, str(dest))

    done = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for _ in pool.map(fetch, pending):
            done += 1
            if done % 100 == 0 or done == len(pending):
                print(f"  fetched {done}/{len(pending)}")
    print(f"done: fetched {len(pending)}, skipped (already local) {skipped}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--download", action="store_true", help="actually download (default: dry-run)")
    parser.add_argument("--workers", type=int, default=10, help="parallel download workers")
    args = parser.parse_args()
    run(download=args.download, workers=args.workers)
