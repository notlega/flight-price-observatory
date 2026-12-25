"""Gold subcommand: build gold analytics tables from local silver Parquet.

Creates the ``gold_base`` golden-rules view (ADR-0007) over a silver Parquet
glob, builds every table in ``collector.gold.GOLD_TABLES`` as zstd Parquet
partitioned by ``origin``/``destination`` under ``--output``, and re-materializes
the partition columns (DuckDB's ``PARTITION_BY`` strips them from the files —
same treatment as silver v2). SQL builders live in ``collector.gold``; this
module orchestrates them.
"""

import argparse
import logging
from pathlib import Path
from typing import Any

from collector.gold import GOLD_TABLES, base_view_sql
from collector.silver import materialize_partition_cols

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


def _sql_literal(value: str) -> str:
    """Escape a value for safe interpolation into a SQL string literal."""
    return value.replace("'", "''")


def _table_row_count(con: Any, table_dir: Path) -> int:
    """Count rows written for one gold table from its Parquet output."""
    glob = _sql_literal((table_dir / "**" / "*.parquet").as_posix())
    row = con.execute(f"SELECT count(*) FROM read_parquet('{glob}')").fetchone()
    return row[0] if row else 0


def build_gold_tables(source_glob: str, output_dir: str) -> dict[str, int]:
    """Build all gold tables as partitioned Parquet. Returns row counts."""
    import duckdb

    output = Path(output_dir)
    con: Any = duckdb.connect()
    try:
        con.execute(base_view_sql(source_glob))
        counts: dict[str, int] = {}
        for name, builder in GOLD_TABLES.items():
            table_dir = output / name
            sql = builder(source_glob)
            con.execute(
                f"COPY ({sql}) TO '{_sql_literal(table_dir.as_posix())}' "
                "(FORMAT PARQUET, PARTITION_BY (origin, destination), "
                "COMPRESSION 'zstd', OVERWRITE_OR_IGNORE)"
            )
            materialize_partition_cols(table_dir)
            counts[name] = _table_row_count(con, table_dir)
            logger.info("Built %s: %d rows", name, counts[name])
    finally:
        con.close()
    return counts


def run(args: argparse.Namespace) -> None:
    """Create the gold base view and build all gold tables."""
    source = str(Path(args.input) / "**" / "*.parquet")
    Path(args.output).mkdir(parents=True, exist_ok=True)

    counts = build_gold_tables(source, args.output)

    for name in sorted(counts):
        print(f"  {name}: {counts[name]:,} rows")
    print(f"Output: {args.output}")
