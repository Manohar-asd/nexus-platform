# NEXUS

### Adaptive AI Workflow Orchestration Platform

NEXUS is an experimental, research-oriented platform for defining, executing, monitoring, and optimizing AI-powered workflows.

The project combines distributed systems engineering with intelligent model routing and adaptive task scheduling.

## Vision

Build a reliable workflow orchestration engine capable of:

- Defining workflows as directed acyclic graphs (DAGs).
- Executing tasks across independent workers.
- Persisting execution state and recovering from failures.
- Supporting retries, leases, heartbeats, and idempotent operations.
- Routing inference requests to locally hosted AI models.
- Adapting scheduling and model selection based on observed performance.
- Providing execution observability and evaluation.

## Technology Stack

| Component | Technology |
|---|---|
| Language | Python 3.12 |
| API | FastAPI |
| Configuration | Pydantic Settings |
| Database | PostgreSQL |
| ORM and migrations | SQLAlchemy, Alembic |
| Message delivery | Redis Streams |
| Local model inference | Ollama |
| Testing | Pytest |
| Linting | Ruff |
| Type checking | Mypy |
| Frontend (planned) | React, TypeScript |

## Architecture Principles

- PostgreSQL is the authoritative source of truth.
- Redis is used for message delivery, not permanent execution state.
- Task execution follows at-least-once delivery semantics.
- Idempotency and recovery are explicit design requirements.
- Core orchestration and scheduling logic will be implemented as part of this project.

## Repository Structure

```text
nexus-platform/
├── apps/
│   └── api/
├── packages/
│   └── nexus_core/
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   └── architecture/
├── infrastructure/
│   └── docker/
├── pyproject.toml
└── uv.lock
```

## Development Setup

Requirements:
- Linux or WSL2
- Python 3.12
- uv

Install dependencies:

```bash
uv sync --all-groups
```

## Development Status

**Status: Early development — initial project scaffold.**

### Roadmap

1. Core workflow and DAG engine.
2. Persistent execution state and task lifecycle.
3. Distributed workers and reliability mechanisms.
4. Local AI inference and intelligent model routing.
5. Adaptive scheduling and evaluation.
6. Observability and dashboard.
7. Benchmarking and research experiments.

## Research Direction

NEXUS will investigate how model selection and resource-aware scheduling can improve the quality, latency, and efficiency of AI-powered workflow execution.

The system will be evaluated against simpler routing and scheduling baselines using reproducible experiments.

---

Built as an independent engineering and research project.