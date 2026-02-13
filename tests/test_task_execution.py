"""
Tests for the Ray Remote Task Execution workflow.

These tests verify the core workflow steps:
  - Runtime initialization and shutdown
  - Remote function definition and submission
  - Result collection via get and wait

Requires a local Ray instance (started automatically by ray.init()).
"""

import pytest
import ray

from src.runtime.manager import RuntimeManager
from src.serialization.object_store import ObjectStoreManager
from src.tasks.definitions import remote_function
from src.tasks.submitter import TaskSubmitter


@pytest.fixture(autouse=True)
def ray_context():
    """Initialize Ray before each test, shutdown after."""
    ray.init(num_cpus=2, ignore_reinit_error=True)
    yield
    ray.shutdown()


# ---------------------------------------------------------------------------
# Test functions
# ---------------------------------------------------------------------------

def _square(x: int) -> int:
    return x * x


def _add(a: int, b: int) -> int:
    return a + b


def _identity(x):
    return x


# ---------------------------------------------------------------------------
# Runtime tests
# ---------------------------------------------------------------------------

class TestRuntimeManager:
    def test_init_and_shutdown(self):
        manager = RuntimeManager()
        # Already initialized by fixture
        assert manager.is_initialized

    def test_get_cluster_resources(self):
        manager = RuntimeManager()
        resources = manager.get_cluster_resources()
        assert "CPU" in resources
        assert resources["CPU"] >= 1

    def test_context_manager(self):
        # Shutdown first to test fresh init via context manager
        ray.shutdown()
        with RuntimeManager() as manager:
            assert manager.is_initialized
        assert not ray.is_initialized()


# ---------------------------------------------------------------------------
# Task definition tests
# ---------------------------------------------------------------------------

class TestRemoteFunction:
    def test_define_and_invoke(self):
        remote_sq = remote_function(_square, num_cpus=1)
        ref = remote_sq.remote(5)
        assert ray.get(ref) == 25

    def test_two_arg_function(self):
        remote_add = remote_function(_add)
        ref = remote_add.remote(3, 7)
        assert ray.get(ref) == 10


# ---------------------------------------------------------------------------
# Task submitter tests
# ---------------------------------------------------------------------------

class TestTaskSubmitter:
    def test_submit_single(self):
        remote_sq = remote_function(_square)
        submitter = TaskSubmitter()
        ref = submitter.submit(remote_sq, args=(4,), name="test-square")
        assert ray.get(ref) == 16
        assert submitter.submitted_count == 1

    def test_submit_batch(self):
        remote_sq = remote_function(_square)
        submitter = TaskSubmitter()
        refs = submitter.submit_batch(remote_sq, [(1,), (2,), (3,)])
        results = ray.get(refs)
        assert results == [1, 4, 9]
        assert submitter.submitted_count == 3

    def test_object_refs_property(self):
        remote_id = remote_function(_identity)
        submitter = TaskSubmitter()
        submitter.submit(remote_id, args=(42,))
        submitter.submit(remote_id, args=(99,))
        assert len(submitter.object_refs) == 2
        assert ray.get(submitter.object_refs) == [42, 99]


# ---------------------------------------------------------------------------
# Object store tests
# ---------------------------------------------------------------------------

class TestObjectStoreManager:
    def test_put_and_get(self):
        store = ObjectStoreManager()
        ref = store.put(42)
        assert store.get(ref) == 42

    def test_put_batch(self):
        store = ObjectStoreManager()
        refs = store.put_batch([1, 2, 3])
        results = store.get_batch(refs)
        assert results == [1, 2, 3]

    def test_wait(self):
        store = ObjectStoreManager()
        remote_sq = remote_function(_square)
        refs = [remote_sq.remote(i) for i in range(5)]
        ready, unready = store.wait(refs, num_returns=2, timeout=10.0)
        assert len(ready) == 2
        assert len(unready) == 3

    def test_wait_all(self):
        store = ObjectStoreManager()
        remote_sq = remote_function(_square)
        refs = [remote_sq.remote(i) for i in range(5)]
        results = store.wait_all(refs)
        assert sorted(results) == [0, 1, 4, 9, 16]
