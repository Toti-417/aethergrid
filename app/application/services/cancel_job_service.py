from __future__ import annotations

from copy import copy

from app.domain.entities.job import Job
from app.domain.exceptions.invalid_job_transition import InvalidJobTransition
from app.domain.repositories.job_repository import JobRepository
from app.domain.value_objects.job_id import JobId
from app.domain.value_objects.tenant_id import TenantId


class CancelJobService:
    """
    Application service responsible for cancelling a job.

    Queued or scheduled jobs are cancelled immediately, no
    subprocess is running yet for them to interrupt. A
    running job instead has its cancellation requested (ADR
    0029): it moves to CANCELLING, and actual termination is
    delivered asynchronously to the worker on its next lease
    renewal, not by this service directly. A job already
    CANCELLING is treated as an idempotent no-op rather than
    forced straight to CANCELLED, since that would mark it
    cancelled before the subprocess is actually confirmed
    dead.
    """

    _MAX_CAS_ATTEMPTS = 16

    def __init__(
        self,
        job_repository: JobRepository,
    ) -> None:
        self._job_repository = job_repository

    def execute(
        self,
        job_id: JobId,
        tenant_id: TenantId,
    ) -> Job | None:
        """
        Cancel a job, or request cancellation of a running
        one, using status-fenced compare-and-swap so a stale
        snapshot never overwrites a concurrent completion,
        start, or scheduling transition.

        Returns:
            The job in its resulting state if found in the
            tenant, otherwise None.
        """
        for _ in range(self._MAX_CAS_ATTEMPTS):
            job = self._job_repository.get_by_id(
                job_id,
                tenant_id,
            )

            if job is None:
                return None

            if job.is_cancelling():
                return job

            expected_status = job.status
            candidate = copy(job)

            if candidate.is_running():
                candidate.request_cancellation()
            else:
                candidate.cancel()

            if self._job_repository.save_if_status(
                candidate,
                expected_status=expected_status,
            ):
                return candidate

        raise InvalidJobTransition(
            f"Job '{job_id}' changed state concurrently too many times during cancellation."
        )
