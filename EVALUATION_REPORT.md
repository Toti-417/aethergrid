# AetherGrid Engineering Evaluation & Distributed Systems Report

**Evaluator:** Toti Putra Pratama  
**Repository:** Fork of `wycliffRotich-dev/aethergrid` (`neuromesh` v0.8.0)  
**Scope:** Codebase investigation, distributed failure-mode analysis, bounded concurrency fix, automated tests, and technical design assessment. Every claim below separates **code-verified behaviour** (observed directly in source files and test runs) from **assumptions / recommendations**.

---

## 1. Execution Lifecycle Overview (Code-Verified)

AetherGrid implements a four-layer Clean Architecture (`domain` -> `application` -> `infrastructure` -> `presentation`) enforced by AST import tests (`tests/architecture/test_layer_dependencies.py`).

1. **Submission (`POST /jobs` -> `CreateJobService`):**
   - `app/presentation/routers/jobs.py` authenticates the API key, enforces rate limits, checks `authorize_job_creation()` (setting `command` requires the `jobs:execute` scope), validates resource requests, and delegates to `CreateJobService.execute()`.
   - `CreateJobService` instantiates `Job` (`JobStatus.SUBMITTED`), calls `job.queue()` (`QUEUED`), persists it via `JobRepository.save()`, and appends a `JobCreated` event. Scheduling is deliberately deferred to the background tick.

2. **Leader-Elected Scheduling & Assignment (`ClusterTickService` -> `SchedulerLoopService` -> `AssignWorkerService` -> `AcquireLeaseService`):**
   - `app/presentation/api.py` (`_run_leader_tick`) gates cluster ticks behind `SchedulerLeadership.try_acquire()`. On PostgreSQL (`PostgresSchedulerLeadership`), this holds a session-level advisory lock (`pg_advisory_unlock` / `SCHEDULER_LOCK_KEY`) on a dedicated autocommit connection.
   - `SchedulerLoopService.execute()` reads `list_available_across_tenants()` nodes (alive within `HEARTBEAT_TIMEOUT = 60s` and `draining == False`) and sorts `QUEUED` jobs across tenants by descending `priority`.
   - `Scheduler.select_node()` enforces same-tenant ownership (`node.tenant_id == job.tenant_id`), liveness, non-draining, label constraint equality, sufficient CPU/memory/VRAM, and chooses the minimum normalized best-fit score (`_fit_score`).
   - Capacity is allocated on the node (`node.allocate`), the job transitions `QUEUED -> SCHEDULED` (`job.assign_to(node.id)`), both are saved, `JobScheduled` is logged, and `AssignWorkerService.execute(job)` searches for an `IDLE` worker on `job.assigned_node_id`.
   - When an `IDLE` worker exists, `AcquireLeaseService.execute()` creates a time-bounded `Lease` (`DEFAULT_LEASE_DURATION = 30s`) backed in PostgreSQL by unique constraints on `leases(worker_id)` and `leases(job_id)`. `worker.accept(job)` moves the worker to `BUSY` with `running_job = job`. If no idle worker is found (`NoAvailableNodeError`), `SchedulerLoopService` rolls back via `job.unschedule()` and `node.release()`.

3. **Execution & Lease Renewal (`WorkerExecutionLoop` or Standalone `scripts/run_agent.py`):**
   - **Standalone agent (`WorkerManagement.AGENT`):** `ClusterTickService` skips `AGENT`-managed workers. `scripts/run_agent.py` registers idempotently per node (`POST /workers` with `managed_by="AGENT"`), runs continuous worker + node heartbeats (`HEARTBEAT_INTERVAL_SECONDS = 5.0s`), and polls `GET /workers/{worker_id}`. Upon receiving `running_job` (which carries `lease_id`), it calls `POST /workers/{worker_id}/jobs/{job_id}/start` (`StartJobService` -> `SCHEDULED -> RUNNING`, `persist_job_started()`), spawns `JobExecutionService.execute()` via a dedicated supervisor module (`app/application/services/job_supervisor.py`, allowlisted environment, own process session/group), and runs a background renewal thread every `DEFAULT_LEASE_DURATION / 3` (`10s`).
   - **In-process workers (`WorkerManagement.DASHBOARD`):** `ClusterTickService` invokes `WorkerExecutionLoop.execute(worker.id)`, which transitions `SCHEDULED -> RUNNING` (if not already started), starts a daemon renewal thread calling `RenewLeaseService.execute()`, runs `JobExecutionService.execute()`, and joins the renewal thread.

4. **Cancellation Delivery & Outcome Reporting (`CancelJobService`, `ReportJobOutcomeService`):**
   - `CancelJobService` transitions `QUEUED` or `SCHEDULED` jobs directly to `CANCELLED`, and transitions `RUNNING` jobs to `CANCELLING` (`cancellation_requested_at` recorded).
   - Active workers learn about `CANCELLING` asynchronously via `RenewLeaseService` / `POST /workers/{id}/lease/renew` (`GetWorkerResponse.running_job.status == "CANCELLING"`), setting `cancel_event` so `JobExecutionService` terminates the subprocess process group (`SIGTERM` then `SIGKILL` after grace period).
   - Completion (`complete`), failure/timeout (`fail`), or confirmed termination (`cancel`) calls `ReportJobOutcomeService` (or internal persistence in `WorkerExecutionLoop`). `ReleaseLeaseService.execute(..., expected_lease_id=lease_id)` fences ownership first (`delete_by_id`), then saves the `IDLE` worker (`running_job = None`), releases `node` capacity, saves the terminal `Job`, and records the domain event.

5. **Reconciliation & Recovery (`ReconciliationLoop`, `RegisterWorkerService`):**
   - After every tick phase, `ReconciliationLoop` executes in fixed order:
     1. `MarkDeadWorkersService`: marks workers past `HEARTBEAT_TIMEOUT` as `OFFLINE` (preserving `running_job` until lease expiry).
     2. `RecoverExpiredLeaseService`: inspects `leases`, atomically deletes expired leases (`LeaseRepository.delete_if_expired()`), records `lease_reclaims`, resets the worker (`worker.recover()`), and calls `reclaim_job()`.
     3. `RecoverOfflineNodeService`: checks nodes whose heartbeat expired; skips any job whose lease is still unexpired (ADR 0053), otherwise atomically deletes the expired lease and calls `reclaim_job()`.
   - `reclaim_job()` releases `node` capacity and moves `CANCELLED` jobs cleanly to terminal cleanup, `CANCELLING` jobs to `CANCELLED` (not retried, ADR 0031), and `SCHEDULED`/`RUNNING` jobs either back to `QUEUED` (consuming a retry if `retry_count < max_retries`) or to `FAILED`.
   - If a standalone agent restarts and calls `RegisterWorkerService`, any abandoned `running_job` on that node's worker is reclaimed atomically with its lease before returning the worker to `IDLE`.

---

## 2. Distributed Systems & Failure Mode Analysis

### Scenario 1: Worker crashes while executing a leased workload
- **Code-verified behaviour:**
  - `run_agent.py` stops sending heartbeats and lease renewals (`keep_lease_alive` dies with the process). If the process died unexpectedly on Linux, the supervisor pipe (`job_supervisor` / `_start_supervised`) closes and kills the job process group (`os.killpg(..., SIGKILL)`), preventing orphaned child processes.
  - On the control plane, `MarkDeadWorkersService` marks the worker `OFFLINE` after `HEARTBEAT_TIMEOUT` (60s), deliberately leaving `running_job` untouched so ownership is resolved exclusively via lease expiration.
  - Once `expires_at` passes (`DEFAULT_LEASE_DURATION = 30s`), `RecoverExpiredLeaseService` calls `lease_repository.delete_if_expired(job_id, tenant_id)`. Only the caller that deletes the row (`rowcount > 0`) proceeds to record a `lease_reclaims` entry, call `worker.recover()` (`IDLE`, `running_job = None`), release `node` resources (`reclaim_job`), and either requeue (`retry_count += 1` -> `QUEUED`) or mark `FAILED` if `max_retries` is exhausted.
  - If the worker restarts and re-registers on the same node (`RegisterWorkerService`), it reclaims any lingering job on its old worker row (ADR 0039) rather than inheriting stale state.
- **Assumptions / edge cases:**
  - Wait time before recovery is bounded by lease duration (30s) + tick interval (1s), assuming control-plane and DB clocks are reasonably aligned. During a crash without supervisor pipe death (e.g., hard power loss on a node, or ungraceful Windows subprocess tree where POSIX `killpg` does not exist), the local OS cleans up processes on reboot, while a partial hang on a still-running node waits for `LEASE_TRUST_WINDOW_SECONDS` expiration.

### Scenario 2: Lease expires while the original worker is still running
- **Code-verified behaviour:**
  - Two safeguards operate simultaneously:
    1. **Worker side (`run_agent.py` & `WorkerExecutionLoop`):** On every lease renewal (`10s` interval), `RenewLeaseService` checks `expected_lease_id`. If reconciliation already deleted the lease (or issued a new lease to another worker), Postgres `UPDATE leases ... WHERE id = ... AND tenant_id = ...` matches 0 rows (`LeaseNotFoundError`), `record_lease_refusal` logs the refusal, HTTP returns `409 Conflict`, and `run_agent.py` sets `lost_lease` (or in `run_job`, once `now >= last_confirmed_at + LEASE_TRUST_WINDOW_SECONDS` during transient failures, it also sets `lost_lease`). `JobExecutionService` sees `lease_lost_event`, terminates the subprocess group, and drops the result without calling `report_outcome`.
    2. **Server side (`ReportJobOutcomeService` / `ReleaseLeaseService`):** Even if the original worker finished right before seeing `409` and posts `/complete` / `/fail` / `/cancel`, `ReportJobOutcomeService` validates `expected_lease_id` against `lease_repository.get_by_worker_id()` and calls `ReleaseLeaseService.execute()`, which executes `DELETE FROM leases WHERE id = %s AND tenant_id = %s` (`delete_by_id`). A missing or replaced lease fails with `409 Conflict` before any state mutation (`worker`, `node`, `job`) occurs.
- **Assumptions / edge cases:**
  - `LEASE_TRUST_WINDOW_SECONDS` is `DEFAULT_LEASE_DURATION - POLL_INTERVAL_SECONDS` (`25s`), measured on the agent's monotonic clock from the start of the last confirmed renewal attempt (`attempted_at`), providing a conservative safety margin against poll lag. However, if an agent thread experiences severe local CPU/GC stalls longer than the lease duration between `lost_lease` detection and subprocess completion, server-side `lease_id` fencing still blocks state corruption, though external side effects produced by the user command during that brief overlap remain outside AetherGrid's transactional control (at-least-once execution for side-effecting workloads).

### Scenario 3: Stale worker attempts to report completion after another worker acquired the workload
- **Code-verified behaviour:**
  - `POST /workers/{worker_id}/jobs/{job_id}/complete` sends `lease_id` (`ReportJobOutcomeRequest`, required UUID per ADR 0036).
  - `ReportJobOutcomeService._get_owning_worker` verifies: (a) worker exists in caller tenant (`WorkerNotFoundError` -> 404), (b) `worker.running_job.id == job_id` (`WorkerJobMismatchError` -> 409). If a different worker acquired the job, the stale worker's `running_job` is already `None` or another job, rejecting with `409`.
  - If the *same* worker was later re-assigned the *same* job, a new `Lease` UUID was generated (`Lease.create()`). `ReportJobOutcomeService` checks `current_lease.id == expected_lease_id`, records a `LeaseRefusal` (`LEASE_NOT_CURRENT`), and `ReleaseLeaseService` executes `delete_by_id(expected_lease_id)`. Since the old lease UUID no longer exists, `LeaseNotFoundError` is raised (`409 Conflict`). Neither the new worker's lease, node allocation, nor job row is touched.
  - `run_agent.py` treats `409` on `report_outcome` as a stale-view termination and drops the result cleanly without crashing or retrying.
- **Assumptions / edge cases:**
  - **Verified gap in sequential ordering (non-transactional multi-repo step):** Inside `ReportJobOutcomeService`, `get_by_worker_id` checks `lease.id == expected_lease_id` and `_finish()` calls `release_lease_service.execute()` before saving `worker`, `node`, `job`. While `delete_by_id` closes the race against concurrent reclaim *before* deletion, there is no database transaction spanning lease deletion + worker save + node release + job save; a process crash after `delete_by_id` but before `job_repository.save` would clear the lease while leaving `worker` `BUSY` (`Worker` and `Job` still attached) and `node` allocated, requiring manual or dead-worker cleanup (see Section 4.1).

### Scenario 4: Two workers attempt to acquire the same available workload concurrently
- **Code-verified behaviour:**
  - Workers do **not** pull directly from a shared unassigned job queue in AetherGrid; assignment is centralized push-to-worker-record by `SchedulerLoopService` -> `AssignWorkerService` -> `AcquireLeaseService`. Workers poll only their own `GET /workers/{worker_id}` endpoint (`run_agent.py`).
  - Multiple API/control-plane instances running `_run_leader_tick` are serialized by `PostgresSchedulerLeadership` (session-level PostgreSQL advisory lock `nm_sched`), so only one scheduler instance executes `SchedulerLoopService` at a time while holding the lock.
  - At the database layer, `schema.sql` enforces `leases.job_id UUID NOT NULL UNIQUE` and `leases.worker_id UUID NOT NULL UNIQUE`. Thus even if two callers bypassed leader election and invoked `AcquireLeaseService` concurrently for the same `job_id`, PostgreSQL rejects the second insert/conflict on `job_id` (note: `PostgresLeaseRepository.save` uses `ON CONFLICT (id) DO UPDATE`, not `ON CONFLICT (job_id)`, so a different lease UUID for the same `job_id` raises `psycopg.errors.UniqueViolation` rather than silently stealing the lease).
- **Assumptions / edge cases:**
  - In `AcquireLeaseService.execute()`, checking `existing = self._lease_repository.get_by_job_id(...)` followed by `self._lease_repository.save(lease)` is check-then-act at the application layer: on `PostgresLeaseRepository`, the DB `UNIQUE(job_id)` constraint prevents duplicate active leases (`UniqueViolation`), whereas on `InMemoryLeaseRepository` (`self._leases[str(lease.job_id)] = lease`), a concurrent caller bypassing locking would overwrite the map entry. Also, `AssignWorkerService` only filters `worker.is_idle()`, so if two scheduler passes ran concurrently without leadership (e.g., split-brain if advisory lock connection dropped mid-tick while a slow DB call hung), two workers could be mutated in-memory before `leases_job_id_key` rejects the second lease, leaving `node.allocate` or `worker.accept` partially written without a cross-repository DB transaction.

### Scenario 5: Control plane becomes unavailable while workers are executing jobs
- **Code-verified behaviour:**
  - `scripts/run_agent.py` uses `call_with_retry()` (unbounded retries on HTTP `429`, `>= 500`, and `httpx.TransportError`, with capped exponential backoff up to `30s` + full jitter and `Retry-After` support) for polling, worker/node heartbeats, and outcome reporting.
  - During job execution (`run_job`), `keep_lease_alive()` treats transient errors differently: it tracks `last_confirmed_at` on the agent's monotonic clock and retries using `min(backoff, trust_deadline - now)` until `LEASE_TRUST_WINDOW_SECONDS` (`25s`).
  - If control-plane outage recovers **before** the lease expires (`< 25s`), lease renewal succeeds and execution continues uninterrupted.
  - If the outage exceeds `LEASE_TRUST_WINDOW_SECONDS`, the agent proactively aborts execution (`lost_lease.set()`), kills its subprocess process group, and does **not** report a potentially conflicting result. Once the control plane returns, reconciliation cleans up the expired lease and either retries the job (if `max_retries > 0`) or marks it `FAILED`.
  - Meanwhile, if the control plane crashed after the worker completed the subprocess and the worker tries to call `report_outcome()`, `call_with_retry` keeps retrying `POST .../complete` across the outage until the server returns (`200` if lease still exists, or `409` if the server reconciled the expired lease while unreachable, in which case the worker cleanly drops the late result).
- **Assumptions / edge cases:**
  - Because `RecoverExpiredLeaseService` depends on the control-plane API process running `_run_cluster_loop`, if *both* control plane and DB are down for minutes and only the control plane restarts later, any active lease whose `expires_at` is in the past will immediately expire and be reclaimed on the first reconciliation tick; an agent that kept running past `LEASE_TRUST_WINDOW_SECONDS` already self-fenced and killed its subprocess to prevent dual execution after recovery.

### Scenario 6: Cancellation request races with workload completion
- **Code-verified behaviour *before* this evaluation's fix:**
  - On `InMemoryJobRepository` (single shared Python `Job` reference in-process), `CancelJobService` vs completion often accidentally raised `InvalidJobTransition` because both threads mutated the same object, though non-atomic check-then-act still raced on `is_running()` vs `complete()`.
  - On non-aliasing repositories (`PostgresJobRepository` and `SqliteJobRepository`), `get_by_id()` constructs an independent `Job` object per call, and `save()` executed an unconditional `INSERT ... ON CONFLICT (id) DO UPDATE SET ... WHERE tenant_id = EXCLUDED.tenant_id`.
  - Consequently, if `CancelJobService.execute()` read `Job` while `RUNNING` (or `SCHEDULED`, or `QUEUED`) and `ReportJobOutcomeService.complete()` (or `StartJobService`, or `SchedulerLoopService`) committed `COMPLETED` (or `RUNNING`, `SCHEDULED`) first, `CancelJobService.save(job)` **silently overwrote** the settled `COMPLETED` row back to `CANCELLING` with `completed_at = NULL` and `exit_code = NULL`! Because the worker had already gone `IDLE` and deleted its lease, that overwritten `CANCELLING` job was permanently stranded with no worker and no lease to ever confirm or reclaim it.
  - Similarly, a stale `SCHEDULED -> CANCELLED` overwrite wiped `started_at` on an actually `RUNNING` job (causing the worker's later `complete()` to raise unhandled `InvalidJobTransition` / HTTP 500), and a stale `QUEUED -> CANCELLED` overwrite wiped `assigned_node_id` to `NULL`.
- **Code-verified behaviour *after* this evaluation's fix:**
  - `CancelJobService.execute()` now performs status-fenced compare-and-swap via `JobRepository.save_if_status(candidate, expected_status=...)` with bounded retry (`_MAX_CAS_ATTEMPTS = 16`):
    - If `ReportJobOutcomeService` commits `COMPLETED` / `FAILED` first, `save_if_status` returns `False`; `CancelJobService` reloads the authoritative state, attempts `candidate.cancel()`, raises `InvalidJobTransition`, and `POST /jobs/{id}/cancel` returns `409 Conflict` while leaving `COMPLETED` (`exit_code`, `completed_at`) untouched.
    - If `StartJobService` commits `RUNNING` first, `CancelJobService` reloads `RUNNING` and atomically transitions `RUNNING -> CANCELLING` (preserving `started_at` and `assigned_node_id`), so the worker receives the kill signal on its next lease renewal.
    - If `CancelJobService` commits `CANCELLING` *first* before `ReportJobOutcomeService` commits `COMPLETED`, `Job._ALLOWED_TRANSITIONS[CANCELLING]` permits `COMPLETED`/`FAILED` (ADR 0029: natural termination before kill delivery wins), and `WorkerExecutionLoop` lines 359-368 preserve `cancellation_requested_at`.

---

## 3. Engineering Implementation Summary

### Problem & Chosen Fix
I chose to fix the **non-atomic job cancellation state transition race (Scenario 6 and adjacent `CancelJobService` races)** via **optimistic status-fenced compare-and-swap (`JobRepository.save_if_status`)** across all three repository backends (`InMemoryJobRepository`, `SqliteJobRepository`, `PostgresJobRepository`) and `CancelJobService`.

### Changes Implemented (Bounded Scope)
- [`app/domain/repositories/job_repository.py`](app/domain/repositories/job_repository.py): Added abstract `save_if_status(job: Job, expected_status: JobStatus) -> bool`.
- [`app/application/services/cancel_job_service.py`](app/application/services/cancel_job_service.py): Updated `CancelJobService.execute()` to read the current job, mutate a shallow `copy(job)` candidate instead of mutating shared references prior to commit, and call `save_if_status(candidate, expected_status)` in a bounded retry loop (`_MAX_CAS_ATTEMPTS = 16`).
- [`app/infrastructure/repositories/postgres_job_repository.py`](app/infrastructure/repositories/postgres_job_repository.py): Extracted `_job_params()` helper (removing parameter serialization duplication) and implemented atomic SQL `UPDATE jobs SET ... WHERE id = %(id)s AND tenant_id = %(tenant_id)s AND status = %(expected_status)s`.
- [`app/infrastructure/repositories/sqlite_job_repository.py`](app/infrastructure/repositories/sqlite_job_repository.py): Extracted `_update_values()` helper and implemented atomic SQLite `UPDATE jobs SET ... WHERE id = ? AND tenant_id = ? AND status = ?`.
- [`app/infrastructure/repositories/in_memory_job_repository.py`](app/infrastructure/repositories/in_memory_job_repository.py): Guarded `save` and `save_if_status` with `threading.RLock()` and enforced atomic `expected_status` + tenant checks before updating the stored `Job` fields.
- [`tests/application/test_cancel_job_concurrency.py`](tests/application/test_cancel_job_concurrency.py): Added deterministic reproduction and verification tests covering:
  1. `CancelJobService` racing `ReportJobOutcomeService.complete()` on SQLite (before fix: `COMPLETED` overwritten to `CANCELLING`; after fix: `InvalidJobTransition` raised and `COMPLETED` preserved).
  2. `CancelJobService` racing `StartJobService.execute()` on SQLite (`SCHEDULED -> RUNNING -> CANCELLING` with `started_at` and `assigned_node_id` preserved).
  3. `CancelJobService` racing `Scheduler` assignment on SQLite (`QUEUED -> SCHEDULED -> CANCELLED` with `assigned_node_id` preserved).
  4. `save_if_status` contract verification (normal success, mismatched status rejection, cross-tenant rejection) across both `InMemoryJobRepository` and `SqliteJobRepository`.
  5. Bounded retry exhaustion check (`_AlwaysConflictingJobRepository`).

### Verification Results (Observed Locally)
- **Before fix (`tests/application/test_cancel_job_concurrency.py`):** 3 failed (reproduced all three races deterministically in `0.28s`).
- **After fix:**
  - `pytest tests/application/test_cancel_job_concurrency.py tests/application/test_cancel_job_service.py tests/architecture tests/supply_chain -v` -> **119 passed in 1.53s** (0 failures, 0 errors; with `NEUROMESH_STORAGE_BACKEND=sqlite`, `NEUROMESH_DB_PATH=:memory:`).
  - `ruff check .` -> **All checks passed!**
  - `mypy --platform linux` -> **Success: no issues found in 296 source files** (`strict = true`).
- **Environment note:** Local verification ran on Windows 11 / Python 3.12 without a local PostgreSQL service or POSIX fork/signal primitives, so `test_postgres_*` contract tests (which require `NEUROMESH_TEST_DATABASE_URL`) and POSIX `os.killpg`/`SIGKILL` supervisor tests were not executed locally; the PostgreSQL SQL query matches the verified SQLite statement and passes `mypy --platform linux` and `ruff`.

---

## 4. Technical Design Assessment

### Top 3 Architectural Risks / Limitations
1. **Non-Transactional Multi-Repository State Transitions (Partial Failure Atomicity):**
   - *Verified in code:* Services such as `ReportJobOutcomeService._finish()`, `SchedulerLoopService.execute()`, `AssignWorkerService.execute()`, and `RecoverExpiredLeaseService.execute()` open independent `self._pool.connection()` context managers per repository call (`PostgresLeaseRepository`, `PostgresWorkerRepository`, `PostgresNodeRepository`, `PostgresJobRepository`) with `autocommit` or per-call commits. There is no shared Unit of Work / SQL transaction across repositories.
   - *Risk:* A crash or transient DB error between `ReleaseLeaseService.execute()` (lease deleted) and `node_repository.save()` / `job_repository.save()` leaves the system in an inconsistent state (e.g., lease gone while worker stays `BUSY` or node capacity stays leaked forever, because lease-expiry reconciliation can no longer see the deleted lease!).
   - *Recommendation:* Introduce an explicit `UnitOfWork` / connection-scoped transaction boundary in the application layer (passed to Postgres/SQLite repositories) so lease deletion/creation, worker transition, node capacity delta, and job status transition commit atomically in one ACID transaction.
2. **Unconditional `JobRepository.save()` Still Exposed to Remaining Read-Modify-Write Callers (`RetryJobService`, `AssignWorkerService`, `StartJobService`, `reclaim_job`):**
   - *Verified in code:* This fix closes the read-modify-save overwrite bug in `CancelJobService`, while `RetryJobService` (two concurrent `POST /jobs/{id}/retry` calls can both read `FAILED` and overwrite `retry_count` / status), `StartJobService` vs `CancelJobService` (if `StartJobService` reads `SCHEDULED` before `CancelJobService` persists `CANCELLED` and saves `RUNNING` after), and `RecoverExpiredLeaseService` vs `WorkerExecutionLoop` still use `job_repository.save(job)`.
   - *Recommendation:* Migrate all job state-mutating services (`RetryJobService`, `StartJobService`, `SchedulerLoopService`) to `save_if_status` or an optimistic version (`version INTEGER NOT NULL DEFAULT 0` monotonically incremented `WHERE version = %(expected_version)s`), eliminating lost updates uniformly without needing per-status conditionals.
3. **Host-Shared Execution Security & Coarse Node/Worker Concurrency Model:**
   - *Verified in code:* In `AssignWorkerService` and `schema.sql`, each worker holds at most one `running_job_id`, and `JobExecutionService` spawns jobs directly as local OS subprocesses (`python -m app.application.services.job_supervisor`) with no container, cgroup, filesystem root, or network namespace isolation. Additionally, `SchedulerLoopService` fetches `list_across_tenants()` and `list_available_across_tenants()` into memory on every 1s tick.
   - *Risk:* At scale (thousands of jobs/nodes), full-table scans degrade tick latency past the 1s tick budget; and in multi-tenant production, a tenant with `jobs:execute` runs arbitrary binaries directly on the worker host OS.

### Lease Ownership & Fencing Assessment
- **What is strong today:** Lease fencing (`expected_lease_id`) is consistently enforced on all three critical worker mutation surfaces: renewal (`RenewLeaseService`, ADR 0038), release (`ReleaseLeaseService`, ADR 0034), and outcome reporting (`ReportJobOutcomeService`, ADR 0036). PostgreSQL enforces uniqueness (`UNIQUE(worker_id)`, `UNIQUE(job_id)`) and cross-tenant integrity (`leases_*_same_tenant` FKs), while `delete_if_expired()` ensures two concurrent reclaimers cannot both reclaim the same expired lease. Refusals and reclaims are even audited (`lease_reclaims`, `lease_refusals`).
- **What remains brittle:**
  1. Reliance on wall-clock `utc_now()` across API servers (NTP skew between multiple API replicas or between API Python `utc_now()` and Postgres clock can prematurely expire or extend a lease). Using PostgreSQL database `now()` consistently in `renew`, `create`, and `delete_if_expired` eliminates inter-host clock skew.
  2. Lack of a monotonic fencing token exposed to downstream data-plane systems (e.g., if a job writes to shared object storage, a stale worker paused before writing cannot be fenced by storage using AetherGrid's internal `lease_id` UUID unless `lease_id` or a monotonic `fencing_token` sequence is propagated to the workload/storage).
  3. Lack of transactional atomicity between lease deletion and worker/node/job cleanup noted above.

### Multi-Node Execution & Resource-Aware Scheduling Approach
- **Current design:** Single-leader `SchedulerLoopService` loads healthy nodes (`last_seen_at` within 60s, `not draining`) and `QUEUED` jobs across tenants, sorts strictly by `priority` (no aging/starvation guard), and runs normalized multi-dimensional best-fit (`(available - req) / capacity` summed across requested CPU, RAM, VRAM).
- **Recommended evolution:**
  1. **Query pushdown & batching:** Replace `list_across_tenants()` with an indexed SQL query for `status = 'QUEUED' ORDER BY priority DESC, submitted_at ASC LIMIT batch_size` (using a partial index `ON jobs (priority DESC, submitted_at) WHERE status = 'QUEUED'`) and filter candidate nodes in SQL using `available_*` predicates.
  2. **Starvation & fairness:** Add effective-priority aging (`priority + age_weight * wait_seconds`) and per-tenant fair-share / concurrency quotas so one noisy tenant's high-priority burst cannot starve other tenants or low-priority work.
  3. **True multi-slot / packed execution:** Support multiple concurrent workers or task slots per node (`node` already tracks aggregate `available` CPU/RAM/VRAM independently of worker count, but `run_agent.py` registers 1 worker per node, capping node concurrency to 1 job at a time regardless of spare capacity).
  4. **Resource enforcement:** Pair logical accounting (`node.allocate`) with OS-level enforcement (Linux cgroups v2 CPU quota/weight, memory hard limits, `CUDA_VISIBLE_DEVICES`/MIG slicing).

### Tenant Isolation & Execution Security Hardening
- **Current strengths (verified):** Every entity carries `tenant_id` resolved strictly from the hashed bearer `ApiKey`; PostgreSQL enforces composite foreign keys (`jobs_assigned_node_same_tenant`, `workers_node_same_tenant`, `workers_running_job_same_tenant`, `leases_worker_same_tenant`, `leases_job_same_tenant`) so cross-tenant joins fail at the DB constraint layer even under application bugs; `jobs:execute` scope gates command creation (ADR 0054); `job_execution_service.py` strips inherited env vars (`allowlist`) and closes proc visibility (`make_unreadable_through_proc`).
- **Hardening roadmap for untrusted multi-tenant workloads:**
  1. **Workload Sandboxing:** Never execute untrusted tenant commands directly under the agent's host UID/namespace. Wrap `job_supervisor` in ephemeral rootless containers / OCI runtime (`runc` / `crun`), Firecracker microVMs, or Linux namespaces (`user`, `pid`, `net`, `mnt` with read-only rootfs, `seccomp`, dropped capabilities, and `RLIMIT_*`/cgroup memory/PID limits).
  2. **API & Agent Least Privilege:** Never share worker agent keys with job creation callers; enforce strict scoped tokens (`worker:agent` separate from `jobs:execute` / `keys:issue`), rotate keys with expiration timestamps, and isolate control-plane API workers per node/tenant pool if hardware multi-tenancy is sensitive.
  3. **SQLite Parity / Production Guard:** SQLite lacks the composite FK enforcement PostgreSQL has; explicitly restrict `NEUROMESH_STORAGE_BACKEND=sqlite` to single-tenant local/dev deployments (`startup` check warning/refusal in multi-tenant mode).

### Observability, Failure Diagnosis & Operational Recovery
- **Current strengths:** Structured JSON root logging (`_JsonFormatter`, `RequestLoggingMiddleware` emitting `method`, `path`, `caller_id`, `status_code`, `duration_ms`), immutable event timeline per job (`events`), dedicated `lease_reclaims` and `lease_refusals` audit tables, and fast `/health/live` + schema-verifying `/health/ready`.
- **Gaps & recommendations:**
  1. **End-to-End Trace Correlation:** Propagate an `X-Request-ID` / W3C `traceparent` + `job_id` + `lease_id` through `run_agent.py`, `WorkerExecutionLoop`, and `ReconciliationLoop` log records so operators can correlate a stalled worker log directly with server-side reclaim/refusal records.
  2. **Prometheus / OpenTelemetry Metrics:** Export tick duration, queue depth & wait-time histogram by tenant, active leases, lease renewal failure rate, `lease_reclaims` counter by reason (`expired_lease`, `offline_node`, `worker_registered`), and scheduling conflict/unschedule counts.
  3. **Workload Log Capture & Operator Recovery:** Persist bounded `stdout`/`stderr` tails or stream pointers (currently `stdout`/`stderr` pipes from `job_supervisor` are not exposed via `/jobs/{id}`), and add a reconciliation sweeper/diagnostic view for orphaned `BUSY` workers or `CANCELLED`/`CANCELLING` jobs without active leases (e.g., from non-transactional crash windows) alongside safe admin force-reclaim APIs.
