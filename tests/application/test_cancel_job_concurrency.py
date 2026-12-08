from __future__ import annotations

import threading
from copy import copy
from datetime import timedelta

import pytest

from app.application.services.cancel_job_service import CancelJobService
from app.application.services.release_lease_service import ReleaseLeaseService
from app.application.services.report_job_outcome_service import (
    ReportJobOutcomeService,
)
from app.application.services.start_job_service import StartJobService
from app.domain.entities.job import Job
from app.domain.entities.lease import Lease
from app.domain.entities.tenant import DEFAULT_TENANT_ID
from app.domain.enums.job_status import JobStatus
from app.domain.exceptions.invalid_job_transition import InvalidJobTransition
from app.domain.repositories.job_repository import JobRepository
from app.domain.value_objects.job_id import JobId
from app.domain.value_objects.node_id import NodeId
from app.domain.value_objects.tenant_id import TenantId
from app.domain.value_objects.worker_id import WorkerId
from app.infrastructure.repositories.in_memory_job_repository import (
    InMemoryJobRepository,
)
from app.infrastructure.repositories.in_memory_lease_repository import (
    InMemoryLeaseRepository,
)
from app.infrastructure.repositories.in_memory_worker_repository import (
    InMemoryWorkerRepository,
)
from app.infrastructure.repositories.sqlite_connection import create_connection
from app.infrastructure.repositories.sqlite_job_repository import (
    SqliteJobRepository,
)
from app.infrastructure.repositories.sqlite_node_repository import (
    SqliteNodeRepository,
)
from tests.support.jobs import make_job
from tests.support.nodes import make_node
from tests.support.workers import make_worker


class _PauseOnFirstGetJobRepository(SqliteJobRepository):
    """
    SQLite-backed repository that lets the first cancel reader pause right after
    reading the initial job snapshot so a concurrent writer can advance the row.
    """

    def __init__(
        self,
        connection,
        *,
        read_observed: threading.Event,
        allow_cancel_write: threading.Event,
    ) -> None:
        super().__init__(connection)
        self._read_observed = read_observed
        self._allow_cancel_write = allow_cancel_write
        self._paused_once = False
        self._gate_lock = threading.Lock()

    def get_by_id(self, job_id: JobId, tenant_id: TenantId) -> Job | None:
        job = super().get_by_id(job_id, tenant_id)
        with self._gate_lock:
            should_pause = not self._paused_once
            if should_pause:
                self._paused_once = True

        if should_pause:
            self._read_observed.set()
            assert self._allow_cancel_write.wait(timeout=5.0)

        return job


class _AlwaysConflictingJobRepository(InMemoryJobRepository):
    """Simulates unbounded concurrent status churn so retry bounds are tested."""

    def save_if_status(
        self,
        job: Job,
        expected_status: JobStatus,
    ) -> bool:
        return False


def test_cancel_racing_completion_does_not_overwrite_completed_job() -> None:
    """
    Reproduces Scenario 6 on SQLite:
    1. CancelJobService reads the job as RUNNING.
    2. ReportJobOutcomeService completes the job, releases the lease, marks
       the worker IDLE, and releases node resources.
    3. CancelJobService resumes with its stale RUNNING snapshot.

    Expected: CancelJobService must NOT overwrite COMPLETED back to CANCELLING
    (which would leave a zombie job with no lease/worker forever); instead it
    must observe the settled outcome and raise InvalidJobTransition.
    """
    conn = create_connection(":memory:")
    try:
        read_observed = threading.Event()
        allow_cancel_write = threading.Event()

        cancel_repo = _PauseOnFirstGetJobRepository(
            conn,
            read_observed=read_observed,
            allow_cancel_write=allow_cancel_write,
        )
        writer_repo = SqliteJobRepository(conn)
        node_repo = SqliteNodeRepository(conn)

        node = make_node(id=NodeId.new())
        node_repo.save(node)

        job = make_job(id=JobId.new())
        job.queue()
        node.allocate(job.resources)
        node_repo.save(node)
        job.assign_to(node.id)

        worker = make_worker(id=WorkerId.new(), node=node)
        worker.ready()
        worker.accept(job)
        worker.start()

        writer_repo.save(job)
        worker_repo = InMemoryWorkerRepository([worker])

        lease = Lease.create(
            worker_id=worker.id,
            job_id=job.id,
            tenant_id=DEFAULT_TENANT_ID,
            duration=timedelta(seconds=30),
        )
        lease_repo = InMemoryLeaseRepository()
        lease_repo.save(lease)

        outcome_service = ReportJobOutcomeService(
            worker_repository=worker_repo,
            job_repository=writer_repo,
            node_repository=node_repo,
            lease_repository=lease_repo,
            release_lease_service=ReleaseLeaseService(
                lease_repository=lease_repo,
                worker_repository=worker_repo,
            ),
        )
        cancel_service = CancelJobService(job_repository=cancel_repo)

        cancel_exc: list[BaseException] = []

        def run_cancel() -> None:
            try:
                cancel_service.execute(job.id, DEFAULT_TENANT_ID)
            except BaseException as exc:
                cancel_exc.append(exc)

        cancel_thread = threading.Thread(target=run_cancel)
        cancel_thread.start()

        assert read_observed.wait(timeout=5.0)

        outcome_service.complete(
            worker.id,
            job.id,
            DEFAULT_TENANT_ID,
            lease_id=lease.id,
            exit_code=0,
        )
        allow_cancel_write.set()
        cancel_thread.join(timeout=5.0)
        assert not cancel_thread.is_alive()

        assert len(cancel_exc) == 1
        assert isinstance(cancel_exc[0], InvalidJobTransition)

        persisted = writer_repo.get_by_id(job.id, DEFAULT_TENANT_ID)
        assert persisted is not None
        assert persisted.status == JobStatus.COMPLETED
        assert persisted.exit_code == 0
        assert persisted.completed_at is not None
    finally:
        conn.close()


def test_cancel_racing_start_transitions_running_job_to_cancelling() -> None:
    """
    1. CancelJobService reads the job as SCHEDULED.
    2. StartJobService starts the job, moving it to RUNNING with started_at set.
    3. CancelJobService resumes with its stale SCHEDULED snapshot.

    Expected: CancelJobService detects the concurrent transition to RUNNING,
    reloads the RUNNING row, transitions it to CANCELLING (preserving
    started_at and assigned_node_id), and does not leave a running worker
    holding a silently CANCELLED job.
    """
    conn = create_connection(":memory:")
    try:
        read_observed = threading.Event()
        allow_cancel_write = threading.Event()

        cancel_repo = _PauseOnFirstGetJobRepository(
            conn,
            read_observed=read_observed,
            allow_cancel_write=allow_cancel_write,
        )
        writer_repo = SqliteJobRepository(conn)
        node_repo = SqliteNodeRepository(conn)

        node = make_node(id=NodeId.new())
        node_repo.save(node)

        job = make_job(id=JobId.new())
        job.queue()
        node.allocate(job.resources)
        node_repo.save(node)
        job.assign_to(node.id)
        writer_repo.save(job)

        worker = make_worker(id=WorkerId.new(), node=node)
        worker.ready()
        worker.accept(job)
        worker_repo = InMemoryWorkerRepository([worker])

        start_service = StartJobService(
            worker_repository=worker_repo,
            job_repository=writer_repo,
        )
        cancel_service = CancelJobService(job_repository=cancel_repo)

        cancel_result: list[Job | None] = []
        cancel_exc: list[BaseException] = []

        def run_cancel() -> None:
            try:
                cancel_result.append(
                    cancel_service.execute(job.id, DEFAULT_TENANT_ID)
                )
            except BaseException as exc:
                cancel_exc.append(exc)

        cancel_thread = threading.Thread(target=run_cancel)
        cancel_thread.start()

        assert read_observed.wait(timeout=5.0)

        start_service.execute(worker.id, job.id, DEFAULT_TENANT_ID)
        allow_cancel_write.set()
        cancel_thread.join(timeout=5.0)
        assert not cancel_thread.is_alive()

        assert cancel_exc == []
        assert len(cancel_result) == 1
        assert cancel_result[0] is not None
        assert cancel_result[0].status == JobStatus.CANCELLING

        persisted = writer_repo.get_by_id(job.id, DEFAULT_TENANT_ID)
        assert persisted is not None
        assert persisted.status == JobStatus.CANCELLING
        assert persisted.started_at is not None
        assert persisted.assigned_node_id == node.id
        assert persisted.cancellation_requested_at is not None
    finally:
        conn.close()


def test_cancel_racing_schedule_preserves_assigned_node_id() -> None:
    """
    1. CancelJobService reads the job as QUEUED (assigned_node_id=None).
    2. Scheduler assigns the job to a node (SCHEDULED, assigned_node_id=node.id).
    3. CancelJobService resumes with its stale QUEUED snapshot.

    Expected: CancelJobService detects the concurrent transition, reloads
    SCHEDULED, and persists CANCELLED with assigned_node_id intact so
    subsequent lease expiry reconciliation still knows which node holds capacity.
    """
    conn = create_connection(":memory:")
    try:
        read_observed = threading.Event()
        allow_cancel_write = threading.Event()

        cancel_repo = _PauseOnFirstGetJobRepository(
            conn,
            read_observed=read_observed,
            allow_cancel_write=allow_cancel_write,
        )
        writer_repo = SqliteJobRepository(conn)
        node_repo = SqliteNodeRepository(conn)

        node = make_node(id=NodeId.new())
        node_repo.save(node)

        job = make_job(id=JobId.new())
        job.queue()
        writer_repo.save(job)

        cancel_service = CancelJobService(job_repository=cancel_repo)
        cancel_result: list[Job | None] = []

        cancel_thread = threading.Thread(
            target=lambda: cancel_result.append(
                cancel_service.execute(job.id, DEFAULT_TENANT_ID)
            )
        )
        cancel_thread.start()

        assert read_observed.wait(timeout=5.0)

        scheduled_copy = writer_repo.get_by_id(job.id, DEFAULT_TENANT_ID)
        assert scheduled_copy is not None
        node.allocate(scheduled_copy.resources)
        node_repo.save(node)
        scheduled_copy.assign_to(node.id)
        writer_repo.save(scheduled_copy)

        allow_cancel_write.set()
        cancel_thread.join(timeout=5.0)
        assert not cancel_thread.is_alive()

        assert len(cancel_result) == 1
        persisted = writer_repo.get_by_id(job.id, DEFAULT_TENANT_ID)
        assert persisted is not None
        assert persisted.status == JobStatus.CANCELLED
        assert persisted.assigned_node_id == node.id
    finally:
        conn.close()


def _assert_save_if_status_contract(repo: JobRepository) -> None:
    job = make_job(id=JobId.new())
    job.queue()
    repo.save(job)

    candidate = copy(job)
    candidate.cancel()

    # Mismatched expected status fails without mutating stored state.
    assert not repo.save_if_status(candidate, expected_status=JobStatus.RUNNING)
    still_queued = repo.get_by_id(job.id, DEFAULT_TENANT_ID)
    assert still_queued is not None
    assert still_queued.status == JobStatus.QUEUED

    # Cross-tenant save_if_status refuses the update.
    other_tenant_copy = copy(candidate)
    other_tenant_copy.tenant_id = TenantId.new()
    assert not repo.save_if_status(
        other_tenant_copy,
        expected_status=JobStatus.QUEUED,
    )

    # Matching expected status applies the update cleanly.
    assert repo.save_if_status(candidate, expected_status=JobStatus.QUEUED)
    cancelled = repo.get_by_id(job.id, DEFAULT_TENANT_ID)
    assert cancelled is not None
    assert cancelled.status == JobStatus.CANCELLED


def test_save_if_status_contract_in_memory_and_sqlite() -> None:
    _assert_save_if_status_contract(InMemoryJobRepository())

    conn = create_connection(":memory:")
    try:
        _assert_save_if_status_contract(SqliteJobRepository(conn))
    finally:
        conn.close()


def test_cancel_job_raises_when_cas_retries_are_exhausted() -> None:
    job = make_job(id=JobId.new())
    job.queue()
    repo = _AlwaysConflictingJobRepository([job])
    service = CancelJobService(job_repository=repo)

    with pytest.raises(InvalidJobTransition):
        service.execute(job.id, DEFAULT_TENANT_ID)

    assert job.status == JobStatus.QUEUED
