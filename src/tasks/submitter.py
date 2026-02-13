"""
Task submission engine for Ray remote execution.

Handles submitting remote function calls to the Ray cluster, managing
ObjectRef futures, and providing batch submission with concurrency control.

In Ray's internal architecture, task submission flows through:
  Ray.task(func, args) -> TaskCaller -> TaskSubmitter -> NativeTaskSubmitter (JNI/C++)
  -> Raylet scheduler -> Worker execution -> Object Store result

This module provides a higher-level Python interface over the same pattern.
"""

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence

import ray

logger = logging.getLogger(__name__)


@dataclass
class TaskResult:
    """Container for a submitted task and its metadata.

    Attributes:
        name: Human-readable task identifier.
        object_ref: Ray ObjectRef pointing to the result in the object store.
        submit_time: Timestamp when the task was submitted.
        args: Arguments passed to the remote function.
    """

    name: str
    object_ref: ray.ObjectRef
    submit_time: float
    args: tuple = field(default_factory=tuple)


class TaskSubmitter:
    """Manages submission of remote tasks to a Ray cluster.

    Provides methods for single and batch task submission, tracking
    submitted tasks and their ObjectRefs for later result collection.

    Example:
        >>> submitter = TaskSubmitter()
        >>> @ray.remote
        ... def square(x):
        ...     return x * x
        >>> refs = submitter.submit_batch(square, [(2,), (3,), (4,)])
        >>> submitter.submitted_count
        3
    """

    def __init__(self) -> None:
        self._submitted: List[TaskResult] = []

    @property
    def submitted_count(self) -> int:
        """Number of tasks submitted so far."""
        return len(self._submitted)

    @property
    def object_refs(self) -> List[ray.ObjectRef]:
        """All ObjectRefs from submitted tasks."""
        return [t.object_ref for t in self._submitted]

    def submit(
        self,
        remote_func: ray.remote_function.RemoteFunction,
        args: tuple = (),
        kwargs: Optional[Dict[str, Any]] = None,
        name: Optional[str] = None,
    ) -> ray.ObjectRef:
        """Submit a single remote task.

        Args:
            remote_func: A Ray remote function (decorated with @ray.remote).
            args: Positional arguments for the function.
            kwargs: Keyword arguments for the function.
            name: Optional name for tracking this task.

        Returns:
            ObjectRef pointing to the task result.
        """
        kwargs = kwargs or {}
        task_name = name or f"task-{self._submitted_count}"
        submit_time = time.time()

        object_ref = remote_func.remote(*args, **kwargs)

        self._submitted.append(
            TaskResult(
                name=task_name,
                object_ref=object_ref,
                submit_time=submit_time,
                args=args,
            )
        )
        logger.debug("Submitted task '%s' with args=%s", task_name, args)
        return object_ref

    @property
    def _submitted_count(self) -> int:
        return len(self._submitted)

    def submit_batch(
        self,
        remote_func: ray.remote_function.RemoteFunction,
        args_list: Sequence[tuple],
        name_prefix: str = "batch",
    ) -> List[ray.ObjectRef]:
        """Submit multiple tasks in parallel.

        All tasks are submitted without waiting, leveraging Ray's
        non-blocking task submission for maximum parallelism.

        Args:
            remote_func: A Ray remote function.
            args_list: Sequence of argument tuples, one per task.
            name_prefix: Prefix for auto-generated task names.

        Returns:
            List of ObjectRefs, one per submitted task.
        """
        refs = []
        for i, args in enumerate(args_list):
            if not isinstance(args, tuple):
                args = (args,)
            name = f"{name_prefix}-{i}"
            ref = self.submit(remote_func, args=args, name=name)
            refs.append(ref)

        logger.info(
            "Submitted batch of %d tasks with prefix '%s'",
            len(refs),
            name_prefix,
        )
        return refs

    def submit_map(
        self,
        func_args_pairs: List[tuple],
    ) -> List[ray.ObjectRef]:
        """Submit multiple different remote functions with their arguments.

        Args:
            func_args_pairs: List of (remote_func, args_tuple) pairs.

        Returns:
            List of ObjectRefs.
        """
        refs = []
        for i, (func, args) in enumerate(func_args_pairs):
            if not isinstance(args, tuple):
                args = (args,)
            ref = self.submit(func, args=args, name=f"map-{i}")
            refs.append(ref)
        return refs

    def get_task_results(self) -> List[TaskResult]:
        """Return all submitted task metadata."""
        return list(self._submitted)

    def clear(self) -> None:
        """Clear the submitted task history."""
        self._submitted.clear()
