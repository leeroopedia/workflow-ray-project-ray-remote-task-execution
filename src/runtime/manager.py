"""
Ray runtime lifecycle manager.

Handles initialization and shutdown of the Ray runtime, mirroring the
lifecycle pattern from Ray's Java API:
  Ray.init()  -> bootstrap runtime, connect to cluster
  Ray.shutdown() -> release resources, disconnect

In cluster mode, init() connects to an existing Ray cluster via the
address parameter. In local mode (default), it starts an embedded
single-node cluster for development and testing.
"""

import atexit
import logging
import signal
import sys
from typing import Any, Dict, Optional

import ray

logger = logging.getLogger(__name__)


class RuntimeManager:
    """Manages the Ray runtime lifecycle.

    Provides safe initialization, health checking, and shutdown of the
    Ray runtime with automatic cleanup on process exit.

    Attributes:
        is_initialized: Whether Ray is currently initialized.

    Example:
        >>> manager = RuntimeManager()
        >>> manager.init()
        >>> assert manager.is_initialized
        >>> manager.shutdown()
    """

    def __init__(self) -> None:
        self._cleanup_registered = False

    @property
    def is_initialized(self) -> bool:
        """Check if Ray runtime is currently initialized."""
        return ray.is_initialized()

    def init(
        self,
        address: Optional[str] = None,
        num_cpus: Optional[int] = None,
        num_gpus: Optional[int] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        logging_level: int = logging.INFO,
        dashboard_host: str = "0.0.0.0",
        ignore_reinit_error: bool = True,
        **kwargs: Any,
    ) -> None:
        """Initialize the Ray runtime.

        Connects to an existing cluster or starts a local one. Registers
        a shutdown hook to ensure cleanup on process exit.

        Args:
            address: Ray cluster address (e.g., "ray://host:10001").
                If None, starts a local single-node cluster.
            num_cpus: Override the detected number of CPUs (local mode).
            num_gpus: Override the detected number of GPUs (local mode).
            runtime_env: Runtime environment configuration (pip packages,
                working directory, environment variables).
            logging_level: Python logging level for Ray's internal logger.
            dashboard_host: Host for the Ray dashboard.
            ignore_reinit_error: If True, suppress error when Ray is
                already initialized (idempotent behavior).
            **kwargs: Additional arguments passed to ray.init().
        """
        if self.is_initialized:
            if ignore_reinit_error:
                logger.info("Ray runtime already initialized, skipping.")
                return
            raise RuntimeError("Ray is already initialized. Call shutdown() first.")

        init_kwargs: Dict[str, Any] = {
            "ignore_reinit_error": ignore_reinit_error,
            "logging_level": logging_level,
            "dashboard_host": dashboard_host,
            **kwargs,
        }

        if address is not None:
            init_kwargs["address"] = address
        if num_cpus is not None:
            init_kwargs["num_cpus"] = num_cpus
        if num_gpus is not None:
            init_kwargs["num_gpus"] = num_gpus
        if runtime_env is not None:
            init_kwargs["runtime_env"] = runtime_env

        logger.info("Initializing Ray runtime (address=%s)...", address or "local")
        context = ray.init(**init_kwargs)
        logger.info(
            "Ray runtime initialized. Dashboard: %s",
            context.dashboard_url or "N/A",
        )

        self._register_cleanup()

    def shutdown(self) -> None:
        """Shutdown the Ray runtime and release all resources.

        Safe to call multiple times. After shutdown, the runtime must
        be re-initialized via init() before submitting tasks.
        """
        if not self.is_initialized:
            logger.debug("Ray runtime not initialized, nothing to shut down.")
            return

        logger.info("Shutting down Ray runtime...")
        ray.shutdown()
        logger.info("Ray runtime shut down successfully.")

    def get_cluster_resources(self) -> Dict[str, float]:
        """Return available cluster resources.

        Returns:
            Dictionary mapping resource name to available quantity.

        Raises:
            RuntimeError: If Ray is not initialized.
        """
        if not self.is_initialized:
            raise RuntimeError("Ray is not initialized. Call init() first.")
        return ray.cluster_resources()

    def get_available_resources(self) -> Dict[str, float]:
        """Return currently available (unused) cluster resources.

        Returns:
            Dictionary mapping resource name to available quantity.

        Raises:
            RuntimeError: If Ray is not initialized.
        """
        if not self.is_initialized:
            raise RuntimeError("Ray is not initialized. Call init() first.")
        return ray.available_resources()

    def _register_cleanup(self) -> None:
        """Register shutdown hooks for clean process exit."""
        if self._cleanup_registered:
            return

        atexit.register(self._atexit_handler)

        original_sigint = signal.getsignal(signal.SIGINT)

        def _sigint_handler(signum: int, frame: Any) -> None:
            logger.info("Received SIGINT, shutting down Ray...")
            self.shutdown()
            if callable(original_sigint):
                original_sigint(signum, frame)
            else:
                sys.exit(1)

        signal.signal(signal.SIGINT, _sigint_handler)
        self._cleanup_registered = True
        logger.debug("Registered shutdown hooks.")

    def _atexit_handler(self) -> None:
        """Handler called at process exit."""
        if self.is_initialized:
            self.shutdown()

    def __enter__(self) -> "RuntimeManager":
        """Context manager entry — initializes runtime if not already."""
        if not self.is_initialized:
            self.init()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Context manager exit — shuts down runtime."""
        self.shutdown()
