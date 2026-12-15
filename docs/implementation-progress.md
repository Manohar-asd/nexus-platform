# Implementation Progress

## Day 9 — Outbox publisher

Complete. The publisher claims outbox rows with leases, routes events to Redis
Streams, and records acknowledgements or retry schedules in independent database
transactions. A persistent worker supports configurable batches, polling,
shutdown, and approximate stream retention.

Day 9 was committed as `9ca92cb` (`feat: add persistent outbox publisher`).

## Day 10 — Redis Streams consumer

Complete. The consumer:

- Creates Redis consumer groups with `MKSTREAM` and safely handles `BUSYGROUP`.
- Reads new messages and reclaims abandoned pending messages with `XAUTOCLAIM`.
- Handles Redis 7+ deleted-entry IDs and does not reclaim messages before the
  configured idle threshold.
- Validates the existing `task.queued` envelope and payload before processing.
- Acknowledges valid messages only after the injected asynchronous processor
  returns. The processor contract requires its durable decision to commit
  first, treats non-`QUEUED` tasks as successful no-ops, and requires
  idempotency so redelivery cannot create duplicate attempts. The consumer
  provides at-least-once delivery; the Day 11A database claim must enforce
  attempt uniqueness atomically.
- Dead-letters malformed messages and confirmed unknown tasks immediately.
  Repeated processing failures are dead-lettered at the configured delivery
  threshold. The dead-letter write precedes acknowledgement and contains the
  original fields, source stream and entry ID, delivery count, failure reason,
  and a stable identity.
- Leaves messages pending on transient database or dead-letter-write failures.
  Redis errors are logged and retried; shutdown is bounded by the configured
  blocking-read interval and does not interrupt an active processor call.
  Cancelling the consumer during processing propagates cancellation and leaves
  the unacknowledged message pending.
- Uses approximate `MAXLEN ~` trimming with a default stream retention of
  100,000 entries. The publisher and consumer retention settings are
  configurable.
- Rejects non-standard JSON constants and non-finite polling/retry intervals.
  Stream IDs are normalized to strings even when the Redis client returns
  bytes.

### Day 10 test coverage

Unit tests cover message parsing and configuration validation. Redis
integration tests cover group creation and existing groups, concurrent consumer
distribution, message acknowledgement ordering, poison and unknown-task
dead-lettering, dead-letter write/ack failures, duplicate delivery, delivery
thresholds, pending recovery and deleted IDs, shutdown/cancellation, Redis
reconnection, and approximate stream retention. PostgreSQL integration tests
verify durable processor decisions before acknowledgement and the confirmed
unknown-task lookup.

### Retention and recovery

PostgreSQL remains the durable source of task state, while the outbox guarantees
that a task dispatch is recorded before Redis publication. Redis trimming can
still remove a published stream entry before a consumer reads it. `XAUTOCLAIM`
cleans up pending references to deleted entries, but cannot recreate their task
messages. The Day 11B queued-task reaper must use PostgreSQL to find stale
`QUEUED` tasks and re-enqueue them through the outbox. That reaper is not part
of Day 10, so recovery from a trimmed, unread entry remains a known limitation
until Day 11B.

Day 10 defines the processor boundary but does not implement task execution or
task-attempt creation; those remain Day 11A work.

## Verification

- `uv run pytest -v` — 110 passed.
- `uv run ruff check .` — passed.
- `uv run ruff format --check .` — passed.
- `uv run alembic check` — no new upgrade operations detected.
- `git diff --check` — passed.
- Supplemental mypy checking is not configured in the project; the consumer
  module passes when imported-module diagnostics are suppressed. The publisher
  check still reports the pre-existing SQLAlchemy `Result.rowcount` typing
  diagnostic in `mark_outbox_published`.

## Day 11A Phase 1 — PostgreSQL worker lifecycle and execution services

Implemented from base commit
`062690269267805ffa7f8b4cabe6fff771c42f55`. The database services provide:

- New worker registration with a fresh ID, active status, database-clock
  heartbeat, and a `worker.registered` event committed atomically. Heartbeats
  update only active workers; lifecycle transitions are row-locked.
- Exact task claims with typed accepted/rejected results. Claims require an
  active worker, a queued task, and a non-terminal workflow run. The worker
  status is read before locking; PostgreSQL locks the workflow run before the
  task. Attempt creation, attempt-count increment, ownership, database lease
  expiry, workflow start, and the `task.claimed` event commit together.
  Availability is enforced by `claim_ready_tasks` during the scheduler's
  READY-to-QUEUED transition; it selects only tasks whose `available_at` has
  arrived. Claims gate only on QUEUED status.
- Database-clock lease renewal, completion, and failure guarded by task,
  attempt, token, worker, and unexpired-lease ownership. Completion persists
  strict JSON results to the task and attempt. Failure uses each task's
  configured attempt limit, schedules retryable failures in `retry_wait`, and
  writes bounded error text. Lifecycle and attempt events share the state
  transaction.
- Exception classification that retries unexpected/transient errors, marks
  malformed messages, confirmed unknown task IDs, and invalid results as
  non-retryable, and propagates cancellation.
- A migration that adds nullable attempt result data and permits worker
  registration events without a workflow run. No Day 11A task handler,
  execution loop, Redis worker loop, consumer change, or Day 11B reaper was
  added.

The original `docs/engineering/reliability-design.md` was recovered and
restored. Its existing content was preserved, with the Day 11A contract
clarifications recorded in the relevant sections.

### Day 11A verification

- `uv run pytest -v` — 134 passed.
- `uv run pytest --cov=packages/nexus_core --cov-report=term-missing -q` — 134
  passed; 94% total core coverage. The new execution and worker service
  modules have 92% coverage each.
- `uv run ruff check .` — passed.
- `uv run ruff format --check .` — passed.
- `uv run alembic check` — no new upgrade operations detected.
- `git diff --check` — passed.
- `uv run mypy packages/nexus_core` reports only the pre-existing
  `messaging/outbox_publisher.py` `Result.rowcount` typing diagnostic recorded
  before Day 11A; no new mypy diagnostics remain.

### Day 11A limitations

A worker that transitions from ACTIVE to DRAINING after the claim's initial
plain status read may still claim one task before the claim commits. This race
is accepted: the worker finishes the task or allows its lease to expire.

### Phase 1 contract-correction verification

- `uv run pytest -q tests/integration/test_worker_execution.py` — 19 passed.
- `uv run pytest -q` — 136 passed.
- `uv run ruff check .` and `uv run ruff format --check .` — passed.
- `uv run alembic check` — no new upgrade operations detected.
- `git diff --check` — passed.
- `uv run mypy packages/nexus_core` reports only the pre-existing
  `messaging/outbox_publisher.py` `Result.rowcount` diagnostic; no new
  diagnostics were reported.

### Final Phase 1 verification

- `uv run pytest -q` — 150 passed.
- Focused worker execution and migration integration tests — 33 passed.
- `uv run ruff check .` — passed.
- `uv run ruff format --check .` — passed.
- `uv run alembic check` — no new upgrade operations detected.
- `git diff --check` — passed.
- Supplemental mypy checking reports only the pre-existing
  `packages/nexus_core/messaging/outbox_publisher.py` `Result.rowcount`
  typing diagnostic; no new diagnostics were reported.
- Development database table counts were unchanged and remained zero
  across the full test suite. The Alembic revision remained
  `ab21db0a9e64`.
- The isolated migration test database was dropped and its removal
  verified.
