"""Task definition and submission utilities for Ray remote execution."""

from src.tasks.definitions import remote_function, batch_remote_functions
from src.tasks.submitter import TaskSubmitter

__all__ = ["remote_function", "batch_remote_functions", "TaskSubmitter"]
