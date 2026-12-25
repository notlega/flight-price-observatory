"""Publish subcommand: upload silver/gold Parquet tiers to Cloudflare R2."""

import argparse
import logging
import os
from pathlib import Path
from typing import Protocol

logger = logging.getLogger(__name__)

DEFAULT_SILVER_DIR = "storage/silver"
DEFAULT_GOLD_DIR = "storage/gold"

TIERS = ("silver", "gold")
_DEFAULT_INPUTS = {"silver": DEFAULT_SILVER_DIR, "gold": DEFAULT_GOLD_DIR}

_ENV_KEYS = ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")


class R2Client(Protocol):
    """Duck-typed subset of the boto3 S3 client used for uploads."""

    def upload_file(self, filename: str, bucket: str, key: str) -> None: ...


def configure_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # type: ignore[reportPrivateUsage]
) -> None:
    """Register the ``publish`` subcommand on ``subparsers``."""
    p = subparsers.add_parser("publish", help="Upload Parquet tiers to R2")
    p.add_argument(
        "--tier",
        choices=TIERS,
        default="silver",
        help="Storage tier to upload (default: silver)",
    )
    p.add_argument(
        "--input",
        type=str,
        default=None,
        help=f"Input Parquet directory (default: per-tier, e.g. {DEFAULT_SILVER_DIR})",
    )
    p.set_defaults(func=run)


def _r2_client() -> R2Client:
    """Build an S3 client for R2, requiring the R2 env vars."""
    import boto3

    missing = [k for k in _ENV_KEYS if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"error: missing env vars: {', '.join(missing)}")

    return boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    )


def _upload_files(
    client: R2Client, input_dir: str, bucket: str, prefix: str = "silver"
) -> int:
    """Upload every Parquet file under ``input_dir``; return the count."""
    count = 0
    for path in sorted(Path(input_dir).rglob("*.parquet")):
        key = f"{prefix}/{path.relative_to(input_dir).as_posix()}"
        client.upload_file(str(path), bucket, key)
        count += 1
    return count


def run(args: argparse.Namespace) -> None:
    """Upload the chosen tier's Parquet to R2 and report the count."""
    client = _r2_client()
    bucket = os.environ["R2_BUCKET"]
    tier = getattr(args, "tier", "silver")
    input_dir = args.input or _DEFAULT_INPUTS[tier]
    count = _upload_files(client, input_dir, bucket, prefix=tier)
    logger.info("Uploaded %d Parquet files", count)
    print(f"Uploaded {count} Parquet files to s3://{bucket}/{tier}/")
