#!/usr/bin/env python3
"""
Basic example: submit simple remote tasks and collect results.

Demonstrates the core Ray remote task execution pattern:
  1. Initialize Ray
  2. Define remote functions with @ray.remote
  3. Submit tasks with .remote()
  4. Collect results with ray.get()
  5. Shutdown Ray

Usage:
    python examples/basic_tasks.py
"""

import ray


def main() -> None:
    # Step 1: Initialize Ray (starts a local cluster)
    ray.init()
    print(f"Ray initialized. Resources: {ray.cluster_resources()}")

    # Step 2: Define remote functions
    @ray.remote
    def square(x: int) -> int:
        return x * x

    @ray.remote
    def add(a: int, b: int) -> int:
        return a + b

    # Step 3: Submit tasks (non-blocking, returns ObjectRef futures)
    refs = [square.remote(i) for i in range(10)]
    add_ref = add.remote(10, 20)

    print(f"Submitted {len(refs) + 1} tasks")

    # Step 4: Collect results (blocks until ready)
    squares = ray.get(refs)
    total = ray.get(add_ref)

    print(f"Squares of 0-9: {squares}")
    print(f"10 + 20 = {total}")

    # Step 5: Shutdown
    ray.shutdown()
    print("Done.")


if __name__ == "__main__":
    main()
