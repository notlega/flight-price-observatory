"""Forecast subcommand: train production models / predict route-date fares.

``--train`` fits both heads on all local silver gold data (read via
``dashboard.data`` connection helpers) and writes artifacts to
``--models-dir`` (default ``storage/models``). ``--predict`` loads those
artifacts and prints per-horizon forecasts for one route-date.
"""

import argparse
import json
import logging
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_GOLD_DIR = "storage/silver_r2"
DEFAULT_MODELS_DIR = "storage/models"
DEFAULT_HORIZONS = (7, 14, 30)


def configure_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # type: ignore[reportPrivateUsage]
) -> None:
    """Register the ``forecast`` subcommand on ``subparsers``."""
    p = subparsers.add_parser(
        "forecast",
        help="Train forecast models or predict a route-date fare",
    )
    p.add_argument(
        "--train",
        action="store_true",
        help="Fit both heads on all data and write artifacts",
    )
    p.add_argument(
        "--predict",
        action="store_true",
        help="Predict fares for one route-date from stored artifacts",
    )
    p.add_argument("--origin", type=str, default="SIN")
    p.add_argument("--destination", type=str, default=None)
    p.add_argument("--dep-date", type=str, default=None, help="YYYY-MM-DD")
    p.add_argument(
        "--input",
        type=str,
        default=DEFAULT_GOLD_DIR,
        help=f"Gold Parquet directory (default: {DEFAULT_GOLD_DIR})",
    )
    p.add_argument(
        "--models-dir",
        type=str,
        default=DEFAULT_MODELS_DIR,
        help=f"Artifacts directory (default: {DEFAULT_MODELS_DIR})",
    )
    p.set_defaults(func=run)


def _connection(args: argparse.Namespace) -> tuple[Any, str]:
    """Open the dashboard seam connection + gold URL (env-backed)."""
    from dashboard.data import gold_url, make_connection

    con = make_connection()
    return con, gold_url()


def run(args: argparse.Namespace) -> None:
    """Dispatch --train / --predict."""
    con, url = _connection(args)
    if args.train:
        from forecasting.train import train_models

        meta = train_models(
            con,
            url,
            args.models_dir,
            horizons=list(DEFAULT_HORIZONS),
        )
        print(f"Trained on data through {meta['train_end']}")
        print(f"Artifacts: {args.models_dir}")
        return

    if not args.predict:
        raise SystemExit("error: choose --train or --predict")
    if not (args.destination and args.dep_date):
        raise SystemExit("error: --predict needs --destination and --dep-date")

    from datetime import date

    from forecasting.predict import forecast_for_date

    rows = forecast_for_date(
        con,
        url,
        args.models_dir,
        args.origin,
        args.destination,
        date.fromisoformat(args.dep_date),
    )
    if not rows:
        print(f"No data for {args.origin}->{args.destination} {args.dep_date}")
        return
    print(json.dumps(rows, indent=2, default=str))
