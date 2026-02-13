# Ray Remote Task Execution

> Execute Python functions as distributed remote tasks on a Ray cluster, with parallel submission and asynchronous result collection.

## Overview

### What is this?

This project demonstrates how to run ordinary Python functions on a distributed cluster using [Ray](https://www.ray.io/). Instead of running computations on a single machine, Ray lets you submit functions as "remote tasks" that execute in parallel across all available CPUs and GPUs in a cluster. Each task returns a lightweight reference (an `ObjectRef`) that you can later use to retrieve the result.

### Why use this?

Without distributed task execution, parallelizing workloads requires manual process management, serialization, networking, and failure handling. Ray abstracts all of this behind a simple API: decorate a function with `@ray.remote`, call it with `.remote()`, and collect results with `ray.get()`. This workflow packages that pattern with proper configuration, error handling, and progressive result collection.

### When to use this?

Use this workflow when you need to:

- Parallelize independent computations across multiple CPUs or machines
- Process data in chunks where each chunk can be handled independently
- Run batch jobs that benefit from horizontal scaling

**Example use cases:**
- Batch data transformation across thousands of files
- Parallel hyperparameter evaluation for ML experiments
- Monte Carlo simulations with independent trials
- Distributed feature extraction pipelines

---

## Quick Start

### Prerequisites

- Python 3.10+
- Ray 2.9+ (`pip install ray`)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-ray-project-ray-remote-task-execution.git
cd workflow-ray-project-ray-remote-task-execution
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full 5-step workflow with default settings (local cluster)
python scripts/run_tasks.py

# Run with more parallel tasks
python scripts/run_tasks.py --num-tasks 50

# Use progressive result collection (ray.wait)
python scripts/run_tasks.py --use-wait --verbose

# Connect to an existing Ray cluster
python scripts/run_tasks.py --address ray://192.168.1.10:10001
```

---

## Project Structure

```
workflow-ray-project-ray-remote-task-execution/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   ├── __init__.py
│   ├── default.yaml            # Default runtime and task configuration
│   └── loader.py               # YAML config loader with typed accessors
├── src/
│   ├── __init__.py
│   ├── runtime/
│   │   ├── __init__.py
│   │   └── manager.py          # Ray runtime init/shutdown lifecycle
│   ├── tasks/
│   │   ├── __init__.py
│   │   ├── definitions.py      # Remote function wrapping utilities
│   │   └── submitter.py        # Task submission engine with batching
│   ├── serialization/
│   │   ├── __init__.py
│   │   └── object_store.py     # Object store put/get/wait operations
│   └── utils/
│       ├── __init__.py
│       └── logging_config.py   # Logging format configuration
├── scripts/
│   ├── run_tasks.py            # Main workflow entry point (5 steps)
│   └── check_cluster.py        # Cluster connectivity check
├── examples/
│   ├── basic_tasks.py          # Minimal remote task example
│   ├── parallel_processing.py  # Parallel chunk processing with wait()
│   └── object_store_sharing.py # Sharing data via the object store
└── tests/
    ├── __init__.py
    └── test_task_execution.py  # Unit tests for all workflow components
```

**Why this structure?** The workflow follows a distributed computing pipeline pattern. Code is organized by responsibility: `runtime/` handles cluster lifecycle, `tasks/` handles function definition and submission, and `serialization/` handles object store interactions. This mirrors Ray's own internal architecture where these are distinct subsystems. The `scripts/` directory provides ready-to-run entry points, while `examples/` offers self-contained demonstrations of individual patterns.

---

## Configuration

The workflow reads settings from `config/default.yaml`. Create `config/local.yaml` for personal overrides.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `runtime.address` | Ray cluster address (`null` = local mode, `"auto"` = detect) | `null` |
| `runtime.num_cpus` | CPU count override for local mode | `null` (auto-detect) |
| `runtime.num_gpus` | GPU count override for local mode | `null` (auto-detect) |
| `tasks.default_num_cpus` | CPUs required per task | `1` |
| `tasks.max_retries` | Retries on worker failure | `3` |
| `results.get_timeout` | Timeout (seconds) for `ray.get()` | `null` (indefinite) |
| `results.wait_num_returns` | Objects to wait for in `ray.wait()` | `1` |
| `logging.level` | Log verbosity | `INFO` |

---

## Detailed Usage

### The 5-Step Workflow

This workflow mirrors the execution pattern defined in Ray's core API:

**Step 1 — Initialize Ray Runtime**
Connect to an existing cluster or start a local one. The `RuntimeManager` registers shutdown hooks for clean process exit.

**Step 2 — Define Remote Functions**
Wrap Python functions with `@ray.remote` (or use the `remote_function()` helper) to make them distributable. Functions must be serializable and their arguments/return values must be serializable through the object store.

**Step 3 — Submit Tasks to Cluster**
Call `.remote()` on remote functions to submit non-blocking tasks. Each call returns an `ObjectRef` immediately — the actual computation runs on a cluster worker. The `TaskSubmitter` class provides batch submission and tracking.

**Step 4 — Collect Results from Object Store**
Use `ray.get()` to block until results are ready, or `ray.wait()` for progressive collection. The `ObjectStoreManager` wraps both patterns with logging and timeout support.

**Step 5 — Shutdown Runtime**
Release cluster resources and disconnect. The `RuntimeManager` handles this automatically via context manager or atexit hooks.

### Advanced Options

```bash
# Custom configuration file
python scripts/run_tasks.py --config config/production.yaml

# Override CPU count for local testing
python scripts/run_tasks.py --num-cpus 8 --num-tasks 100

# Check cluster before running
python scripts/check_cluster.py --address auto
```

### Using the Library Programmatically

```python
from src.runtime.manager import RuntimeManager
from src.tasks.definitions import remote_function
from src.serialization.object_store import ObjectStoreManager

def my_func(x):
    return x ** 2

with RuntimeManager() as runtime:
    remote_fn = remote_function(my_func, num_cpus=1)
    refs = [remote_fn.remote(i) for i in range(10)]

    store = ObjectStoreManager()
    results = store.get_batch(refs)
    print(results)  # [0, 1, 4, 9, 16, 25, 36, 49, 64, 81]
```

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

This project uses standard Python conventions:
- Type hints on all function signatures
- Docstrings with Args/Returns/Example sections
- `logging` module for all output (no print statements in library code)

---

## References

- [Ray Project](https://github.com/ray-project/ray) — Source repository
- [Ray Core Documentation](https://docs.ray.io/en/latest/ray-core/walkthrough.html) — Task and object store walkthrough
- [Ray Java API](https://docs.ray.io/en/latest/ray-core/api/java.html) — Java API reference (this workflow's design is based on the Java API architecture)
- [Ray Architecture](https://docs.ray.io/en/latest/ray-core/ray-internals.html) — Internal architecture overview

---

## License

This project is provided for educational purposes. Ray is licensed under the [Apache License 2.0](https://github.com/ray-project/ray/blob/master/LICENSE).
