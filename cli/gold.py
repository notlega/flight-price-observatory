"""Gold subcommand: build gold analytics tables from local silver Parquet.

Creates the ``gold_base`` golden-rules view (ADR-0007) over a silver Parquet
glob and builds the gold tables into ``--output``. SQL builders live in
``collector.gold``; this module orchestrates them.

Phase 1 skeleton: creates the base view, reports the priced-SGD-fare count,
and prepares the output directory. Tables land incrementally (ADR-0007
deliverables).
"""

import argparse
import logging
from pathlib import Path
from typing import Any

from collector.gold import base_view_sql

logger = logging.getLogger(__name__)

DEFAULT_SILVER_DIR = "storage/silver_r2"
DEFAULT_GOLD_DIR = "storage/gold"


def configure_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # type: ignore[reportPrivateUsage]
) -> None:
    """Register the ``gold`` subcommand on ``subparsers``."""
    p = subparsers.add_parser(
        "gold", help="Build gold analytics tables from silver Parquet"
    )
    p.add_argument(
        "--input",
        type=str,
        default=DEFAULT_SILVER_DIR,
        help=f"Input silver Parquet directory (default: {DEFAULT_SILVER_DIR})",
    )
    p.add_argument(
        "--output",
        type=str,
        default=DEFAULT_GOLD_DIR,
        help=f"Output directory for gold tables (default: {DEFAULT_GOLD_DIR})",
    )
    p.set_defaults(func=run)


def run(args: argparse.Namespace) -> None:
    """Create the gold base view over the silver glob; report priced-fare count."""
    import duckdb

    source = str(Path(args.input) / "**" / "*.parquet")
    Path(args.output).mkdir(parents=True, exist_ok=True)

    con: Any = duckdb.connect()
    try:
        con.execute(base_view_sql(source))
        row = con.execute("SELECT count(*) FROM gold_base").fetchone()
        total = row[0] if row else 0
    finally:
        con.close()

    logger.info("Gold base view ready over %s", source)
    print(f"Gold base: {total:,} priced SGD rows")
    print(f"Output: {args.output}")
