"""
Object store interaction utilities.

Provides helpers for putting objects into and retrieving objects from
Ray's distributed object store, including batch operations and the
wait API for progressive result processing.

In Ray's architecture, the object store (Plasma) holds serialized objects
in shared memory. ObjectRefs act as futures/promises pointing to objects
that may not yet be available. The get() call blocks until the object is
ready; wait() provides non-blocking polling.
"""

import logging
import time
from typing import Any, List, Optional, Tuple

import ray

logger = logging.getLogger(__name__)


class ObjectStoreManager:
    """High-level interface to Ray's distributed object store.

    Provides put/get/wait operations with logging, timeout handling,
    and batch collection utilities.

    Example:
        >>> store = ObjectStoreManager()
        >>> ref = store.put(42)
        >>> store.get(ref)
        42
    """

    def put(self, obj: Any) -> ray.ObjectRef:
        """Store an object in the distributed object store.

        The object is serialized (via cloudpickle/Arrow) and placed in
        shared memory, returning an ObjectRef that any task or driver
        can use to retrieve it.

        Args:
            obj: Any Python object to store.

        Returns:
            ObjectRef pointing to the stored object.
        """
        ref = ray.put(obj)
        logger.debug("Put object into store: %s", ref)
        return ref

    def put_batch(self, objects: List[Any]) -> List[ray.ObjectRef]:
        """Store multiple objects in the object store.

        Args:
            objects: List of Python objects to store.

        Returns:
            List of ObjectRefs.
        """
        refs = [ray.put(obj) for obj in objects]
        logger.debug("Put %d objects into store.", len(refs))
        return refs

    def get(
        self,
        object_ref: ray.ObjectRef,
        timeout: Optional[float] = None,
    ) -> Any:
        """Retrieve a single object from the store.

        Blocks until the object is available or the timeout expires.

        Args:
            object_ref: Reference to the object.
            timeout: Maximum seconds to wait. None means wait indefinitely.

        Returns:
            The deserialized Python object.

        Raises:
            ray.exceptions.GetTimeoutError: If timeout expires.
        """
        start = time.time()
        result = ray.get(object_ref, timeout=timeout)
        elapsed = time.time() - start
        logger.debug("Retrieved object in %.3fs", elapsed)
        return result

    def get_batch(
        self,
        object_refs: List[ray.ObjectRef],
        timeout: Optional[float] = None,
    ) -> List[Any]:
        """Retrieve multiple objects from the store.

        Blocks until all objects are available or the timeout expires.

        Args:
            object_refs: List of object references.
            timeout: Maximum seconds to wait for all objects.

        Returns:
            List of deserialized Python objects.
        """
        start = time.time()
        results = ray.get(object_refs, timeout=timeout)
        elapsed = time.time() - start
        logger.info("Retrieved %d objects in %.3fs", len(results), elapsed)
        return results

    def wait(
        self,
        object_refs: List[ray.ObjectRef],
        num_returns: int = 1,
        timeout: Optional[float] = None,
        fetch_local: bool = True,
    ) -> Tuple[List[ray.ObjectRef], List[ray.ObjectRef]]:
        """Wait for a subset of objects to become ready.

        Non-blocking alternative to get() that returns as soon as
        num_returns objects are available (or timeout expires).

        This mirrors Ray's Java WaitResult which partitions references
        into ready and unready sets.

        Args:
            object_refs: List of object references to wait on.
            num_returns: Number of ready objects to wait for.
            timeout: Maximum seconds to wait. None means wait indefinitely.
            fetch_local: Whether to fetch objects to the local node.

        Returns:
            Tuple of (ready_refs, unready_refs).
        """
        ready, unready = ray.wait(
            object_refs,
            num_returns=num_returns,
            timeout=timeout,
            fetch_local=fetch_local,
        )
        logger.info(
            "Wait result: %d ready, %d unready",
            len(ready),
            len(unready),
        )
        return ready, unready

    def wait_all(
        self,
        object_refs: List[ray.ObjectRef],
        timeout_per_batch: Optional[float] = None,
    ) -> List[Any]:
        """Progressively wait for and collect all results.

        Uses the wait API to process results as they become available,
        rather than blocking on all results at once. This is useful
        for logging progress or applying back-pressure.

        Args:
            object_refs: List of object references.
            timeout_per_batch: Timeout per wait call.

        Returns:
            List of all deserialized results (in completion order).
        """
        remaining = list(object_refs)
        results = []

        while remaining:
            ready, remaining = ray.wait(
                remaining,
                num_returns=1,
                timeout=timeout_per_batch,
            )
            if ready:
                result = ray.get(ready[0])
                results.append(result)
                logger.debug(
                    "Collected %d/%d results",
                    len(results),
                    len(results) + len(remaining),
                )

        logger.info("Collected all %d results.", len(results))
        return results
