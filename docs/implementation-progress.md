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
