#!/usr/bin/env python3
"""
Check Ray cluster connectivity and available resources.

Useful for verifying that your Ray cluster is reachable before
running the full workflow.

Usage:
    python scripts/check_cluster.py
    python scripts/check_cluster.py --address ray://localhost:10001
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.runtime.manager import RuntimeManager
from src.utils.logging_config import configure_logging

logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--address",
        type=str,
        default=None,
        help="Ray cluster address (default: start local cluster).",
    )
    args = parser.parse_args()

    configure_logging(logging.INFO)

    runtime = RuntimeManager()
    try:
        runtime.init(address=args.address)

        logger.info("--- Cluster Resources ---")
        total = runtime.get_cluster_resources()
        for resource, amount in sorted(total.items()):
            logger.info("  %-20s %.1f", resource, amount)

        logger.info("--- Available Resources ---")
        available = runtime.get_available_resources()
        for resource, amount in sorted(available.items()):
            logger.info("  %-20s %.1f", resource, amount)

        logger.info("Cluster check passed.")
    except Exception as e:
        logger.error("Cluster check failed: %s", e)
        sys.exit(1)
    finally:
        runtime.shutdown()


if __name__ == "__main__":
    main()
