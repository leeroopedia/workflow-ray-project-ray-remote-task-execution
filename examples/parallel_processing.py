#!/usr/bin/env python3
"""
Example: parallel data processing with Ray remote tasks.

Shows how to use Ray to parallelize an embarrassingly parallel
workload across available CPUs, with progressive result collection
using ray.wait().

Usage:
    python examples/parallel_processing.py
"""

import time

import ray


@ray.remote
def process_chunk(chunk_id: int, data_size: int) -> dict:
    """Simulate processing a chunk of data.

    In a real application, this could be reading a file partition,
    running a data transformation, or executing a sub-query.
    """
    import time as _time

    _time.sleep(0.2 + 0.1 * (chunk_id % 3))  # Variable processing time
    result = sum(range(chunk_id * data_size, (chunk_id + 1) * data_size))
    return {
        "chunk_id": chunk_id,
        "result": result,
        "data_size": data_size,
    }


def main() -> None:
    ray.init()

    num_chunks = 12
    data_size = 1000

    print(f"Processing {num_chunks} chunks of size {data_size}...")
    start = time.time()

    # Submit all chunks in parallel
    refs = [process_chunk.remote(i, data_size) for i in range(num_chunks)]
    print(f"Submitted {num_chunks} tasks")

    # Collect results progressively using ray.wait()
    remaining = refs
    completed = []

    while remaining:
        ready, remaining = ray.wait(remaining, num_returns=1, timeout=5.0)
        for ref in ready:
            result = ray.get(ref)
            completed.append(result)
            print(
                f"  Chunk {result['chunk_id']:2d} complete "
                f"(result={result['result']:,})"
            )

    elapsed = time.time() - start
    total = sum(r["result"] for r in completed)
    print(f"\nAll {num_chunks} chunks processed in {elapsed:.2f}s")
    print(f"Total result: {total:,}")
    print(f"Throughput: {num_chunks / elapsed:.1f} chunks/sec")

    ray.shutdown()


if __name__ == "__main__":
    main()
