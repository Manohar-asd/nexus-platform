# NEXUS Reliability Design

**Status:** Engineering specification
**Applies to:** Days 10, 11A and 11B
**Primary principle:** PostgreSQL is the authoritative source of execution state. Redis provides message delivery, not execution truth.

> **Document provenance.** This is the original specification with agreed amendments applied during the Day 11A planning review. Original wording is preserved wherever possible. Every changed or added passage is marked **[Amended]** or **[Added]**. Do not silently edit this document to match an implementation. If the implementation contradicts it, report the contradiction.

## 1. Delivery and execution guarantees

NEXUS uses at-least-once message delivery.

A Redis message may be delivered more than once. A worker may execute a task, commit its result, and crash before acknowledging the Redis message.

The system must therefore distinguish:

- Message delivery.
- Task claiming.
- Task attempt creation.
- Task execution.
- Durable task completion.
- Redis acknowledgement.

A duplicate message must never create another active attempt for a task that has already been claimed or completed.

Exactly-once execution is not guaranteed.

External side effects require idempotency support from the handler or the external service.

## 2. Task state machine

The established task states are:

- PENDING
- READY
- QUEUED
- RUNNING
- RETRY_WAIT
- SUCCEEDED
- FAILED
- CANCELLED

Terminal states:

- SUCCEEDED
- FAILED
- CANCELLED

Permitted transitions:

| Current state | Next state | Reason |
|---|---|---|
| PENDING | READY | All dependencies succeeded |
| PENDING | CANCELLED | An upstream dependency failed or was cancelled |
| READY | QUEUED | Scheduler publishes execution intent |
| READY | CANCELLED | Explicit cancellation |
| QUEUED | RUNNING | Worker successfully claims task |
| QUEUED | READY | Queue recovery/reconciliation (stale QUEUED reaper) |
| QUEUED | CANCELLED | Explicit cancellation |
| RUNNING | SUCCEEDED | Handler completed successfully |
| RUNNING | RETRY_WAIT | Retryable handler failure |
| RUNNING | FAILED | Attempts exhausted or non-retryable failure |
| RUNNING | CANCELLED | Explicit cancellation or applicable cancellation policy |
| RETRY_WAIT | READY | Retry delay elapsed |
| RETRY_WAIT | CANCELLED | Explicit cancellation |

All other transitions must be rejected.

**[Amended]** A task becomes READY only when every parent has succeeded. Descendants of a failed or cancelled task are therefore always PENDING. Upstream-failure cancellation only ever applies to PENDING tasks. The CANCELLED rows for READY, QUEUED and RETRY_WAIT exist for explicit (user) cancellation. No cancellation service is built before it is needed.

Any state-machine changes must be reflected consistently in:

- Database constraints.
- SQLAlchemy models.
- Application transition logic.
- Tests.
- Alembic migrations, when necessary.

### Cancellation reasons

Keep CANCELLED as the existing state.

Distinguish why a task was cancelled through structured execution-event data.

For upstream failure, use:

`reason: upstream_failed`

For user cancellation, use:

`reason: user_cancelled`

Do not silently treat these situations as equivalent.

The event payload must also identify the relevant upstream task when applicable.

Do not introduce a new UPSTREAM_FAILED database state unless a documented design review establishes a compelling need and its migration implications.

## 3. Dependency failure propagation

A dependent task may execute only after all its dependencies have succeeded.

When a task enters FAILED **[Amended]** or CANCELLED:

1. Find its dependent tasks.
2. Identify descendants that can no longer execute.
3. Mark those tasks CANCELLED with reason `upstream_failed`.
4. Record structured execution events.
5. Continue allowing independent branches to execute.

**[Amended]** Propagation is transitive and idempotent. In a diamond DAG the same descendant can be reached by two paths. It is cancelled once, and it produces one event.

**[Amended]** For each cancelled descendant, `upstream_task_id` is its immediate parent that is FAILED or CANCELLED. If several parents qualify, use the one with the lowest task ID. This makes the cancellation chain auditable (A failed, B cancelled with upstream A, C cancelled with upstream B).

**[Amended]** Operations that change several task rows (dependency release, descendant cancellation) first lock the WorkflowRun, then lock all affected task rows in ONE statement ordered by ascending ID, then re-verify state. They never lock rows one by one in traversal order.

Use transactional state transitions and appropriate row locking.

**[Amended] Mandatory lock order.** Every transaction that needs to lock both a WorkflowRun and task rows must lock in this order:

1. Read the task's `run_id` without locking.
2. Lock the WorkflowRun row.
3. Lock task rows. When locking several rows of the same table, lock them in ascending ID order.
4. Re-verify state and ownership.
5. Apply transitions and commit.

For transactions that require both locks, the WorkflowRun-before-Task order is mandatory. Never lock a task before its WorkflowRun in such a transaction.

**[Amended] Scheduler exemption:** The existing `claim_ready_tasks()` operation is exempt from this lock order. It locks Task rows using `FOR UPDATE SKIP LOCKED`, updates scheduling state without modifying `workflow_run_id`, and inserts foreign-key-free OutboxEvent rows. It must not subsequently acquire a WorkflowRun lock in the same transaction. Any operation requiring both locks must follow the mandatory WorkflowRun-before-Task order.

**[Amended]** The exemption holds only because `claim_ready_tasks()` never waits for a lock and takes no lock on a WorkflowRun row. It uses `SKIP LOCKED`, so rows locked by others are skipped. It stamps `queued_at` with `clock_timestamp()` when it moves a task from READY to QUEUED. It inserts no `execution_events`, because the `workflow_run_id` foreign key of an execution event takes a key-share lock on the WorkflowRun row, which would make the scheduler wait. Any change that makes it wait for a lock, insert an execution event, or reference a `workflow_runs` row through a foreign key removes the exemption and requires design review. Its priority, creation-time and ID ordering is unchanged.

Concurrent parent completion or failure must not produce inconsistent dependency states. Locking the run first serializes completions within a run, which prevents two parents each concluding the other is still unfinished.

A dependent task must never become READY when any required parent has failed.

## 4. Workflow run completion

A WorkflowRun remains RUNNING while any task remains non-terminal.

**[Added]** A WorkflowRun moves to RUNNING on the first successful task claim, and only from its initial status. A terminal run is never modified.

Independent branches continue executing even when another branch fails.

The workflow run becomes terminal only when every task is terminal.

Final status rules:

- SUCCEEDED: every task succeeded.
- FAILED: every task is terminal, and at least one task is FAILED or was CANCELLED by upstream failure (reason `upstream_failed`).
- CANCELLED: the workflow was explicitly cancelled and every task is terminal.

The implementation must inspect the existing WorkflowRun status constraints and update them only if the required transitions are not supported.

Run completion must be concurrency-safe. Two tasks completing concurrently must not cause premature workflow completion or conflicting terminal statuses.

**[Amended]** Run finalization (Day 11B) is one shared check. Every transition of a task into a terminal state runs it inside that transition's own transaction, after the task transition, under the run lock already held. The transitions are: success, final failure, upstream cancellation, and failure by lease recovery. The check finalizes the run only when every task is terminal. A terminal run is never modified again.

**[Amended]** A task cancelled by upstream failure counts as failed for finalization. Run-level CANCELLED is reserved for a future explicit run-cancellation feature and is not implemented in Day 11B. Run-level output and error aggregation is deferred. Task-level `result_data` and error information are preserved unchanged.

## 5. Separate retry mechanisms

NEXUS has two independent retry layers.

### 5.1 Task execution retries

These belong to PostgreSQL task execution.

A handler failure:

1. Completes the current attempt with a failure result.
2. Updates task attempt information.
3. Evaluates retry eligibility against `max_attempts`.
4. Transitions the task to RETRY_WAIT if another attempt is allowed.
5. Transitions to FAILED when retries are exhausted or the failure is non-retryable.
6. Commits the durable result.
7. Acknowledges the Redis message.

**[Amended]** Step 7 is retained from the original for reference only. The Redis message is acknowledged after the claim decision commits (section 6), not after the handler finishes. By the time a handler fails, the message is already acknowledged.

The scheduler later promotes eligible RETRY_WAIT tasks to READY.

Redis must not redeliver a handler failure merely to implement the task retry policy.

**[Added]** Retry eligibility at failure time is `attempt_number < max_attempts`. Lease-expiry recoveries (Day 11B) count toward `max_attempts`, which bounds crash loops.

**[Added] Failure classification.**

- Non-retryable: NonRetryableError, unknown task type, malformed handler input, result serialization failure.
- Retryable: RetryableTaskError and any unexpected Exception.
- `asyncio.CancelledError` is never a handler failure. It is re-raised, and the worker loop decides what to do.

**[Amended] Retry backoff (Day 11B).** A retryable failure below `max_attempts` sets `available_at = clock_timestamp() + delay`, where

`delay = LEAST(base_delay * 2^(attempt_number - 1), max_delay)`

`attempt_number` is the number of the attempt that just failed. Defaults: `base_delay` 5 s, `max_delay` 300 s (delays 5, 10, 20, 40, 80, 160, 300, 300 ...). The policy is global, set through validated application settings, with no per-task overrides and no jitter, so retry behavior is deterministic and testable. The exponent is capped so large attempt numbers cannot overflow. One shared function computes the delay and is used by both the failure path and lease-expiry recovery. Only `max_attempts` is per task.

(Day 11A set `available_at` to the current time with no delay. Day 11B replaces that.)

### 5.2 Poison-message handling

A poison message is a message that cannot be parsed or processed sufficiently to identify and safely dispatch its intended task.

Examples:

- Missing required fields.
- Invalid event ID.
- Invalid task ID.
- Unsupported message format.
- Permanently malformed payload.

A poison message must not create a task attempt.

**[Amended]** Deterministic poison (malformed JSON, missing or invalid fields, unsupported format, a task ID confirmed absent by a durable database lookup, or a message whose run identity differs from the task's `run_id`) is dead-lettered immediately. Waiting for redelivery cannot fix it. A configurable maximum delivery count applies to messages that repeatedly crash the consumer.

**[Added]** A transient PostgreSQL or Redis failure never classifies a valid message as poison.

When a message is dead-lettered:

1. Write the original message and failure metadata to `nexus:tasks:dead`.
2. Include the original stream and message ID.
3. Include a stable dead-letter identifier.
4. Include the delivery count and failure reason.
5. Acknowledge the original message only after the dead-letter write succeeds.

If the process crashes after writing the dead-letter entry but before XACK, another delivery may create a duplicate dead-letter entry. This is acceptable and must be handled through stable dead-letter identity.

Never acknowledge a poison message before durable dead-letter publication.

A handler execution failure is not a poison message.

## 6. Redis consumer acknowledgement rules

**[Amended]** A valid task message is acknowledged only after its durable **claim decision** commits. The handler's later outcome is tracked in PostgreSQL by the attempt and lease, not by the Redis message. The consumer's processor never runs the handler. It returns a typed claim outcome after the claim transaction commits, and the worker loop then executes the handler.

Outcomes and their consumer behavior:

| Outcome | Meaning | Consumer behavior |
|---|---|---|
| Claimed | Durable claim committed | Acknowledge, then the worker executes the handler |
| NotClaimed: not_queued | Durable decision: task already RUNNING or terminal, or otherwise not QUEUED | Acknowledge, do nothing |
| NotClaimed: task_not_found | Permanent invalidity | Dead-letter per section 5.2, then acknowledge |
| NotClaimed: worker_not_active | **Not** a durable decision about the task | Do **not** acknowledge. The worker stops reading |
| Task/run mismatch | Permanent invalidity | Dead-letter per section 5.2 |
| Database error | Transient | Propagate. Do not acknowledge. Leave the message pending |

If database processing fails:

- Do not acknowledge the message.
- Allow pending-message recovery.
- Ensure the next delivery checks durable task state before claiming.

If the task is no longer QUEUED, acknowledge the message and do nothing.

This includes tasks that are already RUNNING, SUCCEEDED, FAILED or CANCELLED.

A message referring to an unknown task must follow the documented poison-message policy.

**[Added]** A worker's consumer reads exactly one message at a time, and only when the worker is idle. Reading a batch would claim tasks the worker cannot start, and their leases would expire.

## 7. Stream retention and trimming

Use configurable approximate Redis stream trimming with `MAXLEN ~`.

Retention must be substantially higher than the expected normal backlog.

Approximate trimming may remove entries that are still pending in a consumer group.

XAUTOCLAIM may consequently return IDs whose underlying stream entries no longer exist.

**[Added]** The consumer must handle the deleted-ID list returned by XAUTOCLAIM (Redis 7+) so the pending list does not accumulate ghost entries.

This must not compromise task correctness.

PostgreSQL remains authoritative, and the queued-task reaper described below must be able to recreate missing delivery intents from durable task state.

Monitor pending counts, stream lengths and reaper activity.

## 8. Worker ownership and task leases

Each worker process executes at most one task at a time.

A worker claims the exact task ID received in the Redis message.

It must not claim an arbitrary eligible task simply because a message arrived.

The claim operation must:

1. **[Added]** Check the worker with a plain read before taking any lock. An unknown or non-ACTIVE worker returns `worker_not_active`.
2. Read the task's `run_id` without locking. A missing task returns `task_not_found`.
3. **[Amended]** Lock the WorkflowRun, then lock the specified task (section 3 lock order).
4. Confirm its state is QUEUED, otherwise return `not_queued`.
5. Confirm it is eligible for execution.
6. Create a new TaskAttempt with `attempt_number` equal to the task's attempt count plus one, and increment the count on the task.
7. Generate a unique lease token.
8. **[Added]** Set the lease expiry to `clock_timestamp() + lease_ttl`, evaluated after the locks are acquired.
9. Record worker ownership.
10. Transition the task to RUNNING.
11. **[Added]** Set the WorkflowRun to RUNNING only from its initial status.
12. **[Added]** Emit `task.claimed` once.
13. Commit the transaction before invoking the handler.

If the task is not QUEUED, no new attempt is created.

**[Added]** The unique constraint on (task_id, attempt_number) is the last line of defense against duplicate attempts.

Lease ownership must be validated on every state-changing operation.

A stale worker must not:

- Complete a newer attempt.
- Fail a newer attempt.
- Renew another worker's lease.
- Change the current task state.
- Release dependencies.

Use task ID, attempt ID and lease token together where appropriate.

### 8.1 Worker lifecycle [Added]

- Each process start registers a new Worker row with a unique worker ID. The worker name is human readable and need not be unique. A restart never reuses an old ID.
- Allowed transitions: ACTIVE to DRAINING, DRAINING to OFFLINE, and ACTIVE to OFFLINE. OFFLINE is terminal. A heartbeat from an OFFLINE worker is rejected.
- Only ACTIVE workers may claim tasks.
- A worker heartbeat updates a timestamp only and writes no event.
- `worker.registered` is emitted exactly once per registration.
- Worker status changes never modify task ownership and never fail tasks. Lease expiry is the single authority on task ownership.

### 8.2 Execution events [Amended]

Each event is written once, in the same transaction as its state change, and never on
rejection or rollback. Every transition writes an `ExecutionEvent`. Only `task.ready` and
`task.queued` also write an `OutboxEvent` (the existing convention). The other events are
execution events only until a consumer for `nexus:events` exists. Existing events and
payloads of earlier milestones are not changed.

| Event | Required payload fields | Also an outbox event |
|---|---|---|
| `worker.registered` | `worker_id`, `name`, `hostname` (no task or attempt identifiers) | no |
| `task.claimed` | `task_id`, `attempt_id`, `attempt_number`, `worker_id` | no |
| `task.succeeded` | `task_id`, `attempt_id`, `attempt_number`, `worker_id` | no |
| `task.retry_scheduled` | `task_id`, `workflow_run_id`, `attempt_id`, `attempt_number`, `worker_id`, `error_type`, `retryable`, `available_at` | no |
| `task.failed` | `task_id`, `workflow_run_id`, `attempt_id`, `attempt_number`, `worker_id`, `error_type`, `retryable` | no |
| `task.ready` | `task_id`, `workflow_run_id` | yes |
| `task.cancelled` | `task_id`, `workflow_run_id`, `reason` (`upstream_failed`), `upstream_task_id` | no |
| `task.requeued` | `task_id`, `workflow_run_id`, `reason` | no |

Notes:

- `task.queued` (the scheduler's existing outbox event) is unchanged. A requeued task goes
  QUEUED to READY, and the scheduler's normal `task.queued` follows, so `task.requeued` has no
  outbox event of its own.
- Retry and failure events written by lease recovery take `worker_id` from the abandoned
  attempt row and carry `reason: lease_expired`. Events caused by worker shutdown carry
  `reason: worker_shutdown`.
- `task.failed` is never written for a failure that is being retried.
- There is no separate `task.started` event. Lease renewals and worker heartbeats write no events.
- Tests pin the exact key set of every event.

## 9. Heartbeats and lease renewal

### 9.0 Lease semantics [Added]

- `lease_expires_at = clock_timestamp() + lease_ttl`. All lease creation and comparison uses PostgreSQL `clock_timestamp()`, never `now()` (the transaction start time, which goes stale while a transaction waits on a lock) and never worker clocks.
- `lease_ttl` is an explicit, validated parameter (positive and finite).
- An expired lease cannot be renewed, even if recovery has not started.
- A completion or failure arriving after expiry is rejected, even if recovery has not yet run.
- A RUNNING task whose lease has expired stays RUNNING until Day 11B recovery.

Long-running handlers require a background lease-renewal coroutine.

The heartbeat interval must be configurable and shorter than the lease TTL **[Amended]** (at most one third of it).

Lease renewal must be conditional on the active attempt and lease token.

**[Added]** Renewal is a single conditional UPDATE on the task (RUNNING, matching attempt ID, matching lease token, unexpired lease) and checks the affected row count. It does not take the WorkflowRun lock. A row count of zero means ownership is lost.

If renewal fails:

1. The worker must treat ownership as lost.
2. Cancel the running handler task.
3. Stop attempting task completion or failure transitions.
4. Allow the lease recovery mechanism to determine the next valid outcome.

**[Added] Two failure modes.**

- Renewal reports "not owner" or "expired": ownership is lost immediately. Cancel the handler and write no outcome.
- Renewal raises a database or connectivity error: ownership is unknown. Do not cancel yet.
  - Record a monotonic timestamp immediately before sending every renewal request.
  - If that request succeeds, store its timestamp as `last_success_started_at`.
  - Wrap each request in a timeout no longer than the heartbeat interval.
  - On every loop iteration, including after a timeout or error, check whether `now - last_success_started_at >= lease_ttl`. If so, treat ownership as lost and cancel the handler.

The monotonic-clock decision is a conservative worker-side optimization, not the authority on ownership. PostgreSQL remains authoritative. `complete_task` and `fail_task` independently reject expired leases and mismatched attempt IDs or lease tokens, whatever the worker believes.

Handlers must be asynchronous and cooperative for cancellation to work.

Cancellation cannot guarantee that an external side effect has been reversed. A handler may already have completed an external operation before cancellation takes effect.

**[Amended]** Pass the task ID to the handler as the idempotency key. It stays the same across attempts, so a side effect performed by a crashed attempt is not repeated by the next one. The attempt ID and attempt number are passed separately for diagnostics only.

Handlers performing external side effects must forward the idempotency key to the external system when supported. It does not make side effects idempotent by itself. Handlers that cannot forward it are at-least-once.

Document this limitation clearly. Do not claim that Python task cancellation guarantees immediate termination of arbitrary external work.

### 9.1 Graceful shutdown [Added]

1. Stop reading new messages and set the worker DRAINING.
2. Wait for the active task up to a configurable grace period.
3. If it has not finished, cancel the handler. While the lease is still valid, record a retryable failure with `reason: worker_shutdown` through the normal ownership checks. If the lease has already expired, record nothing and leave it to Day 11B recovery.
4. Set the worker OFFLINE.

Never close shared database or Redis resources.

### 9.2 Completion and failure transactions [Added]

Both use the section 3 lock order, then verify RUNNING state, attempt ID, lease token and an unexpired lease (`clock_timestamp()`), and reject without any state change or event on mismatch.

Completion validates JSON-serializability (`json.dumps(allow_nan=False)`) **before** opening the transaction. Unserializable output raises `ResultNotSerializableError` and changes no state. The worker converts it into a non-retryable failure through the failure service. On success it persists the result on the task and attempt, marks the attempt and task SUCCEEDED, clears the task's lease token, lease expiry and worker assignment, and emits `task.succeeded`. Dependency release and run finalization (Day 11B) are added inside this same transaction, after the success transition.

Failure applies the retry rule in section 5.1, clears the task's lease and worker fields (the attempt row keeps them for history), and emits `task.retry_scheduled` or `task.failed`. Dependency release or upstream-failure handling and run finalization (Day 11B) are added inside this same transaction, after the failure transition.

## 10. Scheduler and recovery responsibilities

The scheduler/recovery service is implemented in Day 11B.

It must perform three distinct responsibilities.

### 10.1 Ready-task scheduling

Reuse the existing `claim_ready_tasks()` implementation.

Do not duplicate or replace its locking and outbox behavior.

The scheduler loop periodically invokes it and ensures that newly eligible work is eventually published.

### 10.2 Retry promotion

Find RETRY_WAIT tasks whose `available_at` timestamp has passed.

Under appropriate row locks:

- Promote them to READY.
- Record an execution event.
- Allow the existing scheduler and outbox mechanism to publish them.

Two scheduler processes must not promote the same task twice.

**[Added]** The scheduler sweep also promotes any PENDING task whose parents have all succeeded. This is a backstop in case dependency release was missed.

### 10.3 Stale QUEUED task reaper

Detect tasks that remain QUEUED beyond a configurable delivery timeout.

Before implementation, inspect the Task model and determine whether it already has a reliable queue timestamp.

Do not assume `updated_at` accurately represents the time a task entered QUEUED.

If no reliable timestamp exists, add a dedicated `queued_at` timestamp through an Alembic migration.

The reaper must:

- Lock eligible tasks.
- Confirm they remain QUEUED.
- Confirm they exceed the delivery timeout.
- **[Amended]** Transition them QUEUED to READY, clear `queued_at`, and let `claim_ready_tasks()` and the existing outbox flow publish a fresh `task.queued` event. This reuses existing infrastructure and prevents repeated republication of the same stale task.
- Avoid creating duplicate recovery events during concurrent reaper execution.

A stale queued task must remain recoverable even if its original Redis message was lost or trimmed.

### 10.4 Operating parameters and transaction rules [Added]

- `queued_at` is stamped with `clock_timestamp()` when a task moves READY to QUEUED and is
  cleared on every transition out of QUEUED (to READY by the reaper, to RUNNING by a claim). A
  database check requires `queued_at` whenever a task is QUEUED. The delivery timeout is
  measured from `queued_at`.
- Defaults, all validated and independently configurable: delivery timeout 60 s, scheduler
  poll interval 5 s, recovery poll interval 5 s, batch size 100. Zero and negative values are
  rejected. These are starting values, not performance guarantees.
- Recovery processes one WorkflowRun per transaction. It selects runs with
  `FOR UPDATE SKIP LOCKED`, so a busy run is skipped and retried on the next poll and one hot
  run cannot starve the others. Completion and failure services still wait for the run lock.
  After the run lock it applies the multi-row locking rule of section 3.
- Each recovery operation revalidates state after taking its locks. Repeated polling must not
  produce duplicate transitions or duplicate events.
- All persisted scheduling and recovery decisions use PostgreSQL `clock_timestamp()`.
- The recovery process is a dedicated process, not part of the API lifespan. It does no Redis
  or handler work inside a database transaction. The task-handler worker loop is not part of
  Day 11B.

### Scheduler loop ownership

Day 11B owns the persistent scheduler/recovery loop.

Reuse the lifecycle, dependency-injection, logging and shutdown patterns established by the Day 9 publisher worker.

Do not introduce an additional task scheduler framework.

## 11. Expired RUNNING lease recovery

Expired RUNNING task attempts must be recoverable.

Recovery must:

1. Identify expired leases using database time.
2. **[Amended]** Read the `run_id`, lock the WorkflowRun, then lock the relevant task and attempt (section 3 lock order).
3. Confirm that the lease is still expired.
4. Ensure no valid newer attempt owns the task.
5. Close the abandoned attempt with an appropriate failure/recovery classification.
6. Move the task to RETRY_WAIT or FAILED according to its retry policy. **[Added]** Recoveries count toward `max_attempts`.
7. Record execution events.
8. Preserve stale-worker protection.

Two recovery processes racing must not create conflicting outcomes.

Do not assume a worker process has stopped merely because its heartbeat is delayed. The lease policy (section 9.0) defines when ownership expires.

**[Added]** Worker offline detection only marks workers. It never fails tasks or changes ownership.

**[Amended]** An abandoned attempt has no exception to classify. Recovery closes it as failed with `error_type` `LeaseExpired`, `retryable` true and `reason` `lease_expired`. Recovery does not increment `attempt_count`, because the claim already counted the attempt. It applies the section 5.1 rule: below `max_attempts` the task goes to RETRY_WAIT with the shared backoff, otherwise to FAILED (with `retryable` still true). A transition into FAILED runs the shared run-finalization check and upstream cancellation of section 3 in the same transaction.

## 12. Transaction boundaries

Never hold a database transaction open during:

- Redis network operations.
- Handler execution.
- Long-running model inference.
- External service requests.

Commit task ownership before handler execution.

**[Amended]** Commit the durable claim decision before acknowledging the Redis message. Commit the durable execution outcome (completion or failure) in its own transaction.

Use separate transactions for independent state transitions where necessary.

The database is authoritative when reconciling Redis and PostgreSQL state.

## 13. End-to-end reliability demonstration

The reliability demonstration must use:

- Real PostgreSQL.
- Real Redis.
- Independent worker processes.
- A real scheduler process.
- A submitted multi-stage DAG.
- A forced worker termination using an operating-system process signal.

The demonstration must:

1. Submit a DAG.
2. Start the scheduler and two workers.
3. Allow a worker to begin a task.
4. Forcefully terminate that worker mid-task.
5. Allow the lease to expire.
6. Recover the abandoned task.
7. Complete the workflow using the surviving worker.

Measure these separately:

- Configured lease TTL.
- Configured heartbeat interval.
- Time from process termination to lease expiry.
- Time from lease expiry to recovery detection.
- Time from recovery detection to successful workflow completion.
- Total termination-to-recovery duration.

Report actual measurements only.

The expected recovery delay is influenced by lease TTL, heartbeat interval, recovery polling interval and task execution time.

Do not describe a single measured result as a universal guarantee.

## 14. Required reliability invariants

All critical tests must establish these invariants:

1. A task is never double-claimed.
2. A stale lease can never modify current task state.
3. Duplicate message delivery never creates a second attempt for an already claimed task.
4. Two concurrent recovery processes produce one valid outcome.
5. **[Amended]** A message is never acknowledged before its durable processing outcome commits. For a task message, that outcome is the claim decision (section 6).

Use real PostgreSQL and Redis integration tests for concurrency and delivery behavior.

Use deterministic synchronization rather than timing-dependent sleeps wherever possible.

**[Added]** Contention tests must prove blocking rather than assume it: record each session's `pg_backend_pid()`, poll a separate observer connection until `pg_blocking_pids()` names the lock holder (hard deadline), use distinct `application_name` values, and only then release the holder or run the probe. Lease expiry in tests is simulated with SQL, never sleeps.

Property-based testing is optional and should only be added when Hypothesis is already available and meaningfully improves invariant coverage.

## 15. Implementation constraints

- Inspect existing models and migrations before changing the schema.
- Preserve Days 1–8 functionality.
- Reuse the existing scheduler, publisher and outbox services.
- Do not duplicate infrastructure.
- Do not introduce unnecessary abstractions.
- Do not weaken existing tests.
- Keep all state transitions explicit.
- Keep database constraints consistent with application logic.
- Document migration and rollback behavior.
- Preserve at-least-once delivery semantics.
- Do not claim exactly-once execution.
- Update implementation progress after each completed milestone.

## 16. Known limitations [Added]

- Every claim takes the WorkflowRun lock, so claims within one run are serialized. This is accepted for correctness and can be measured in the Day 13 demonstration.
- Until Day 11B recovery exists, a RUNNING task with an expired lease stays RUNNING.
- Handler cancellation cannot reverse external side effects already performed.