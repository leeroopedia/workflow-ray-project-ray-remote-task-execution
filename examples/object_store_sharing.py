#!/usr/bin/env python3
"""
Example: sharing data between tasks via the Ray object store.

Demonstrates how to use ray.put() to store large objects once in the
distributed object store, then pass ObjectRefs to multiple tasks.
This avoids re-serializing large arguments for each task.

Usage:
    python examples/object_store_sharing.py
"""

import ray


@ray.remote
def process_with_shared_data(shared_data_ref: list, index: int) -> int:
    """Process one element using shared data stored in the object store."""
    return shared_data_ref[index] * 2


@ray.remote
def aggregate(values: list) -> dict:
    """Aggregate a list of values."""
    return {
        "sum": sum(values),
        "count": len(values),
        "mean": sum(values) / len(values) if values else 0,
    }


def main() -> None:
    ray.init()

    # Store a large dataset once in the object store
    large_dataset = list(range(1000))
    dataset_ref = ray.put(large_dataset)
    print(f"Stored dataset in object store: {dataset_ref}")

    # Submit multiple tasks that all reference the same stored data
    # Each task receives an ObjectRef, not a copy of the data
    refs = [
        process_with_shared_data.remote(dataset_ref, i)
        for i in range(10)
    ]

    results = ray.get(refs)
    print(f"Processed results: {results}")

    # Pass task results directly to another task (task chaining)
    # The ObjectRefs from process_with_shared_data flow directly
    # to aggregate without the driver fetching intermediate results
    agg_ref = aggregate.remote(results)
    agg_result = ray.get(agg_ref)
    print(f"Aggregated: {agg_result}")

    ray.shutdown()
    print("Done.")


if __name__ == "__main__":
    main()
