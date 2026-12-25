"""CLI entry point dispatching to convert and search subcommands."""

import argparse
import logging


def _configure_logging(verbose: bool) -> None:
    """Configure root logging at debug or info, quieting noisy libraries."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)


def main() -> None:
    """Parse argv and dispatch to the chosen subcommand."""
    parser = argparse.ArgumentParser(
        description="Flight Price Observatory CLI",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    from cli.convert import configure_parser as configure_convert
    from cli.forecast import configure_parser as configure_forecast
    from cli.gold import configure_parser as configure_gold
    from cli.publish import configure_parser as configure_publish
    from cli.search import configure_parser as configure_search
    from cli.transform import configure_parser as configure_transform

    configure_search(subparsers)
    configure_convert(subparsers)
    configure_transform(subparsers)
    configure_publish(subparsers)
    configure_forecast(subparsers)
    configure_gold(subparsers)

    args = parser.parse_args()
    _configure_logging(args.verbose)
    args.func(args)


if __name__ == "__main__":
    main()
