"""
Remote function definition utilities.

Wraps user-defined Python functions with Ray's @ray.remote decorator,
applying resource requirements and configuration options.

In Ray's architecture, a remote function is a stateless function that can be
executed on any worker in the cluster. The function must be serializable
(via cloudpickle) and all arguments/return values must be serializable
through the Ray object store.
"""

import logging
from typing import Any, Callable, Dict, Optional

import ray

logger = logging.getLogger(__name__)


def remote_function(
    func: Callable,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    resources: Optional[Dict[str, float]] = None,
    max_retries: int = 3,
) -> ray.remote_function.RemoteFunction:
    """Wrap a Python function as a Ray remote function.

    This applies @ray.remote with the specified resource requirements,
    producing a RemoteFunction that can be submitted to the cluster
    via .remote().

    Args:
        func: The Python callable to make remote-executable.
        num_cpus: Number of CPUs required per task invocation.
        num_gpus: Number of GPUs required per task invocation.
        resources: Custom resource requirements (e.g., {"TPU": 1}).
        max_retries: Maximum number of retries on worker failure.

    Returns:
        A Ray RemoteFunction that can be invoked with .remote().

    Example:
        >>> def square(x):
        ...     return x * x
        >>> remote_square = remote_function(square, num_cpus=1)
        >>> ref = remote_square.remote(5)
        >>> ray.get(ref)
        25
    """
    options: Dict[str, Any] = {}
    if num_cpus is not None:
        options["num_cpus"] = num_cpus
    if num_gpus is not None:
        options["num_gpus"] = num_gpus
    if resources is not None:
        options["resources"] = resources
    options["max_retries"] = max_retries

    remote_func = ray.remote(**options)(func)
    logger.info(
        "Defined remote function '%s' with resources: cpus=%s, gpus=%s",
        func.__name__,
        num_cpus,
        num_gpus,
    )
    return remote_func


def batch_remote_functions(
    funcs: Dict[str, Callable],
    default_num_cpus: Optional[float] = None,
    default_num_gpus: Optional[float] = None,
) -> Dict[str, ray.remote_function.RemoteFunction]:
    """Wrap multiple functions as Ray remote functions.

    Args:
        funcs: Mapping of name to callable.
        default_num_cpus: Default CPU requirement for all functions.
        default_num_gpus: Default GPU requirement for all functions.

    Returns:
        Mapping of name to RemoteFunction.

    Example:
        >>> def add(a, b): return a + b
        >>> def mul(a, b): return a * b
        >>> remotes = batch_remote_functions({"add": add, "mul": mul})
        >>> ray.get(remotes["add"].remote(2, 3))
        5
    """
    remote_funcs = {}
    for name, func in funcs.items():
        remote_funcs[name] = remote_function(
            func,
            num_cpus=default_num_cpus,
            num_gpus=default_num_gpus,
        )
    logger.info("Defined %d remote functions: %s", len(remote_funcs), list(remote_funcs.keys()))
    return remote_funcs
