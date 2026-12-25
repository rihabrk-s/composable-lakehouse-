"""Command line of the batch data generator."""

from __future__ import annotations

import argparse
from datetime import date

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging
from lakehouse.ingestion.generator import generate_batch


def main() -> None:
    """Generate the landing files of one batch."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", type=date.fromisoformat, required=True)
    parser.add_argument("--days", type=int, default=1, help="days of history in the batch")
    args = parser.parse_args()
    configure_logging()
    config = Config.load()
    generate_batch(
        config.get("batch.landing_dir"), args.batch_date, days=args.days, **config.get("generator")
    )


if __name__ == "__main__":
    main()
