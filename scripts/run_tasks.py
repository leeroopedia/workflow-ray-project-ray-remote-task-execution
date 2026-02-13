#!/usr/bin/env python3
"""
Run the Ray Remote Task Execution workflow.

Executes the full 5-step workflow:
  1. Initialize Ray runtime
  2. Define remote functions
  3. Submit tasks to cluster
  4. Collect results from object store
  5. Shutdown runtime

Usage:
    python scripts/run_tasks.py
    python scripts/run_tasks.py --config config/default.yaml
    python scripts/run_tasks.py --address ray://localhost:10001
    python scripts/run_tasks.py --num-tasks 20 --num-cpus 4
    python scripts/run_tasks.py --help
"""

import argparse
import logging
import sys
import time
from pathlib import Path

# Ensure project root is on the path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.loader import (
    get_logging_level,
    get_runtime_config,
    get_task_config,
    load_config,
)
from src.runtime.manager import RuntimeManager
from src.serialization.object_store import ObjectStoreManager
from src.tasks.definitions import remote_function
from src.tasks.submitter import TaskSubmitter
from src.utils.logging_config import configure_logging

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# User-defined functions to execute remotely
# ---------------------------------------------------------------------------

def square(x: int) -> int:
    """Compute the square of x."""
    return x * x


def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b


def slow_computation(n: int) -> int:
    """Simulate a CPU-intensive task."""
    import time as _time

    _time.sleep(0.5)  # Simulate work
    return sum(range(n))


# ---------------------------------------------------------------------------
# Main workflow
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to YAML configuration file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--address",
        type=str,
        default=None,
        help="Ray cluster address (overrides config). Use 'auto' for existing cluster.",
    )
    parser.add_argument(
        "--num-cpus",
        type=int,
        default=None,
        help="Number of CPUs for local mode (overrides config).",
    )
    parser.add_argument(
        "--num-tasks",
        type=int,
        default=10,
        help="Number of parallel tasks to submit (default: 10).",
    )
    parser.add_argument(
        "--use-wait",
        action="store_true",
        help="Use ray.wait() for progressive result collection.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    args = parser.parse_args()

    # Load configuration
    config = load_config(args.config)
    log_level = logging.DEBUG if args.verbose else get_logging_level(config)
    configure_logging(log_level)

    runtime_config = get_runtime_config(config)
    task_config = get_task_config(config)

    # CLI overrides
    if args.address is not None:
        runtime_config["address"] = args.address
    if args.num_cpus is not None:
        runtime_config["num_cpus"] = args.num_cpus

    # -----------------------------------------------------------------------
    # Step 1: Initialize Ray Runtime
    # -----------------------------------------------------------------------
    logger.info("=" * 60)
    logger.info("Step 1: Initialize Ray Runtime")
    logger.info("=" * 60)

    runtime = RuntimeManager()
    runtime.init(**runtime_config)

    resources = runtime.get_cluster_resources()
    logger.info("Cluster resources: %s", resources)

    # -----------------------------------------------------------------------
    # Step 2: Define Remote Functions
    # -----------------------------------------------------------------------
    logger.info("=" * 60)
    logger.info("Step 2: Define Remote Functions")
    logger.info("=" * 60)

    remote_square = remote_function(
        square,
        num_cpus=task_config.get("default_num_cpus", 1),
        max_retries=task_config.get("max_retries", 3),
    )
    remote_add = remote_function(add, num_cpus=1)
    remote_slow = remote_function(slow_computation, num_cpus=1)

    logger.info("Defined 3 remote functions: square, add, slow_computation")

    # -----------------------------------------------------------------------
    # Step 3: Submit Tasks to Cluster
    # -----------------------------------------------------------------------
    logger.info("=" * 60)
    logger.info("Step 3: Submit Tasks to Cluster")
    logger.info("=" * 60)

    submitter = TaskSubmitter()
    store = ObjectStoreManager()

    # Submit batch of square tasks
    square_args = [(i,) for i in range(args.num_tasks)]
    start_time = time.time()
    square_refs = submitter.submit_batch(remote_square, square_args, name_prefix="square")
    submit_elapsed = time.time() - start_time
    logger.info("Submitted %d square tasks in %.3fs", args.num_tasks, submit_elapsed)

    # Submit a few add tasks using object store references
    ref_a = store.put(100)
    ref_b = store.put(200)
    add_ref = remote_add.remote(ref_a, ref_b)
    logger.info("Submitted add task with object store references")

    # Submit slow computation tasks
    slow_refs = submitter.submit_batch(
        remote_slow, [(1000,), (2000,), (5000,)], name_prefix="slow"
    )
    logger.info("Submitted 3 slow computation tasks")

    # -----------------------------------------------------------------------
    # Step 4: Collect Results from Object Store
    # -----------------------------------------------------------------------
    logger.info("=" * 60)
    logger.info("Step 4: Collect Results from Object Store")
    logger.info("=" * 60)

    if args.use_wait:
        # Progressive collection using ray.wait()
        logger.info("Using ray.wait() for progressive result collection...")
        square_results = store.wait_all(square_refs)
    else:
        # Batch collection using ray.get()
        logger.info("Using ray.get() for batch result collection...")
        get_timeout = config.get("results", {}).get("get_timeout")
        square_results = store.get_batch(square_refs, timeout=get_timeout)

    logger.info("Square results: %s", square_results)

    add_result = store.get(add_ref)
    logger.info("Add result (100 + 200): %s", add_result)

    slow_results = store.get_batch([r for r in slow_refs])
    logger.info("Slow computation results: %s", slow_results)

    total_tasks = args.num_tasks + 1 + 3  # squares + add + slows
    total_elapsed = time.time() - start_time
    logger.info(
        "Completed %d tasks in %.3fs (%.1f tasks/sec)",
        total_tasks,
        total_elapsed,
        total_tasks / total_elapsed if total_elapsed > 0 else 0,
    )

    # -----------------------------------------------------------------------
    # Step 5: Shutdown Runtime
    # -----------------------------------------------------------------------
    logger.info("=" * 60)
    logger.info("Step 5: Shutdown Runtime")
    logger.info("=" * 60)

    runtime.shutdown()
    logger.info("Workflow completed successfully.")


if __name__ == "__main__":
    main()
