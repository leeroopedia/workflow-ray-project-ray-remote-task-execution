"""
Logging configuration for the Ray Remote Task Execution workflow.

Provides a consistent logging format across all modules.
"""

import logging
import sys


def configure_logging(level: int = logging.INFO) -> None:
    """Configure root logger with a standard format.

    Args:
        level: Logging level (e.g., logging.INFO, logging.DEBUG).
    """
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )

    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    # Avoid duplicate handlers on repeated calls
    if not root_logger.handlers:
        root_logger.addHandler(handler)
