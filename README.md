# Distributed Task Queue

A distributed asynchronous job-processing platform built with Python,
FastAPI, PostgreSQL, and Redis Streams. The platform supports concurrent
workers, durable job management, automatic retries, failure recovery,
dead-letter queues, observability, and versioned Docker deployments
with automatic rollback.

![Python](https://img.shields.io/badge/Python-3.12-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1)
![Redis](https://img.shields.io/badge/Redis-Streams-DC382D)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)
![Tests](https://img.shields.io/badge/Tests-652-success)
![Coverage](https://img.shields.io/badge/Application%20Coverage-100%25-success)
![CI](https://github.com/GitCode344/distributed-task-queue/actions/workflows/ci.yml/badge.svg)

## Overview

The Distributed Task Queue decouples job submission from execution,
allowing applications to submit computational workloads through a REST
API while independent background workers process jobs asynchronously.

PostgreSQL maintains durable job state, Redis Streams coordinates
distributed execution, and a transactional outbox ensures that job
creation and scheduling intent are persisted atomically.

The platform is designed around reliability, concurrency, failure
recovery, testability, and operational visibility.

## Key Features

### Distributed Job Processing

- REST API for asynchronous job submission and status retrieval.
- Redis Streams consumer groups for distributed task execution.
- Concurrent, independently scalable worker processes.
- Extensible task registry for registering new task handlers.
- Atomic job claiming to prevent competing workers from claiming
  the same execution attempt.

### Reliability and Fault Tolerance

- Transactional outbox pattern for durable job scheduling.
- Automatic retries with bounded exponential backoff.
- Recovery of abandoned and stale running jobs.
- Redis pending-message recovery and acknowledgment handling.
- Persistent dead-letter queue for terminal failures.
- Dead-letter replay with execution history and lineage tracking.
- Recovery from temporary Redis outages without resubmitting jobs.

### Database Management

- PostgreSQL persistence using SQLAlchemy.
- Structured job, outbox, and dead-letter data models.
- Transactional state transitions and database constraints.
- Alembic schema migrations with automated migration tests.

### Observability

- Prometheus metrics collection and health monitoring.
- Provisioned Grafana dashboard containing 20 panels.
- Eight automated Prometheus alerting rules.
- HTTP request rates, error rates, latency, and active requests.
- Job status, retry activity, dead-letter records, and queue backlog.
- PostgreSQL, Redis, and consumer-group availability monitoring.

### DevOps and Deployment

- Multi-stage Docker images for runtime and testing environments.
- Docker Compose orchestration with persistent storage.
- Non-root application containers and read-only root filesystems.
- GitHub Actions continuous integration.
- Automated tests, coverage enforcement, and security scanning.
- Git-versioned Docker release images.
- Deployment preflight checks and health verification.
- Automatic rollback to the previous verified release.
- Persistent active-release configuration.

## Technology Stack

| Category | Technologies |
| --- | --- |
| Programming Language | Python 3.12 |
| Backend | FastAPI, Uvicorn, Pydantic |
| Database | PostgreSQL, SQLAlchemy |
| Message Queue | Redis Streams, Consumer Groups |
| Database Migrations | Alembic |
| Testing | pytest, pytest-cov, unittest |
| Containerization | Docker, Docker Compose |
| Continuous Integration | GitHub Actions |
| Security Scanning | Trivy |
| Monitoring | Prometheus, Grafana |
| Deployment Automation | Bash, Python |
| Version Control | Git, GitHub |

## System Architecture

The platform consists of independently operating components:

| Component | Responsibility |
| --- | --- |
| FastAPI API | Job submission, retrieval, replay, health and metrics |
| PostgreSQL | Durable job state, outbox events and dead-letter records |
| Outbox Dispatcher | Publishes persisted scheduling events to Redis |
| Redis Streams | Distributes execution messages to worker consumers |
| Worker Processes | Claim, execute and finalize asynchronous jobs |
| Recovery Services | Recover stale jobs and pending messages |
| Prometheus | Collects metrics and evaluates alerting rules |
| Grafana | Visualizes platform health and operational metrics |

### Architecture Diagram

```mermaid
flowchart TD
    Client[Client Application] -->|REST API| API[FastAPI]
    API -->|Atomic job and outbox creation| DB[(PostgreSQL)]
    DB -->|Unpublished events| Dispatcher[Outbox Dispatcher]
    Dispatcher -->|Publish jobs| Redis[(Redis Streams)]

    Redis -->|Consumer group| W1[Worker 1]
    Redis -->|Consumer group| W2[Worker 2]
    Redis -->|Consumer group| W3[Worker 3]

    W1 -->|Persist execution state| DB
    W2 -->|Persist execution state| DB
    W3 -->|Persist execution state| DB

    Dispatcher -->|Recover stale jobs| DB
    W1 -->|Recover and acknowledge messages| Redis
    W2 -->|Recover and acknowledge messages| Redis
    W3 -->|Recover and acknowledge messages| Redis

    Prometheus[Prometheus] -->|Scrape metrics| API
    Grafana[Grafana] -->|Query metrics| Prometheus

    classDef backend fill:#0f766e,color:#fff,stroke:#115e59
    classDef storage fill:#1d4ed8,color:#fff,stroke:#1e40af
    classDef workers fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef monitoring fill:#b45309,color:#fff,stroke:#92400e

    class API,Dispatcher backend
    class DB,Redis storage
    class W1,W2,W3 workers
    class Prometheus,Grafana monitoring
```

### Job Execution and Recovery Workflow

```mermaid
flowchart TD
    A[Submit Job] --> B[Atomically Persist Job and Outbox]
    B --> C[QUEUED]
    C --> D[Dispatcher Publishes Event]
    D --> E[Redis Streams]
    E --> F[Worker Atomically Claims Job]
    F --> G[RUNNING]
    G --> H{Execution Outcome}

    H -->|Success| I[COMPLETED]
    H -->|Retryable Failure| J{Attempts Remaining?}
    J -->|Yes| K[Schedule Retry with Backoff]
    K --> C
    J -->|No| L[FAILED]
    H -->|Permanent Failure| L

    G -->|Stale Execution Detected| R[Job Recovery]
    R --> J

    L --> M[Persistent Dead-Letter Queue]
    M -->|Replay Request Creates New Job| B

    classDef success fill:#15803d,color:#fff,stroke:#166534
    classDef failure fill:#b91c1c,color:#fff,stroke:#991b1b
    classDef active fill:#1d4ed8,color:#fff,stroke:#1e40af
    classDef recovery fill:#b45309,color:#fff,stroke:#92400e

    class I success
    class L,M failure
    class C,G active
    class J,K,R recovery
```

Job submission persists the job and its outbox event in a single
database transaction. The dispatcher publishes eligible events to
Redis Streams, where workers compete to claim execution attempts.

Retryable failures schedule additional attempts using bounded
exponential backoff. Terminal failures are persisted in the dead-letter
queue. Replaying a dead-letter record creates a new job while preserving
the original execution history.

## Getting Started

### Prerequisites

- Git
- Docker Engine or Docker Desktop
- Docker Compose v2 or later
- Bash, curl, and OpenSSL
- Python 3.12 for local development and deployment utilities
- Available local ports: 8001, 9090, and 3000

### Installation

Clone the repository using an account with repository access:

```bash
git clone https://github.com/GitCode344/distributed-task-queue.git
cd distributed-task-queue
```

Create the local environment configuration without overwriting
existing settings:

```bash
if [ ! -f .env ]; then
    cp .env.example .env
fi
```

Generate a local Grafana administrator password:

```bash
if [ ! -f .env.grafana ]; then
    (
        umask 077
        printf 'GF_SECURITY_ADMIN_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env.grafana
    )
fi
```

The environment files are excluded from version control.
The bundled database credentials are intended only for isolated
local development environments.

### Start the Platform

For a fresh installation, build and launch the application,
three worker replicas, PostgreSQL, Redis, Prometheus, and Grafana:

```bash
docker compose -f docker-compose.app.yml -f docker-compose.monitoring.yml up -d --build --scale worker=3
```

The migration service automatically initializes the database schema
before the application services start.

Inspect the running services:

```bash
docker compose -f docker-compose.app.yml -f docker-compose.monitoring.yml ps
```

Verify application and monitoring availability:

```bash
curl -fsS http://127.0.0.1:8001/health
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
```

Allow the services time to initialize before checking their health.

For an existing versioned deployment, use the persisted release
configuration rather than rebuilding the active release image.

### Service Access

| Service | Local URL |
| --- | --- |
| FastAPI | http://127.0.0.1:8001 |
| Swagger UI | http://127.0.0.1:8001/docs |
| OpenAPI schema | http://127.0.0.1:8001/openapi.json |
| Application health | http://127.0.0.1:8001/health |
| Application metrics | http://127.0.0.1:8001/metrics |
| Prometheus | http://127.0.0.1:9090 |
| Grafana | http://127.0.0.1:3000 |

Sign in to Grafana using the username `admin` and the password
stored in the local `.env.grafana` file. The platform dashboard
and Prometheus data source are automatically provisioned.

## API Usage

### Submit an Asynchronous Job

```bash
curl -X POST http://127.0.0.1:8001/jobs \
    -H 'Content-Type: application/json' \
    -d '{"task_type":"example","payload":{"value":15},"max_attempts":3}'
```

The API returns HTTP 201 with a job identifier and its current state.
Job execution proceeds asynchronously through the dispatcher and
worker processes.

### Retrieve Job Status

Replace `JOB_ID` with the identifier returned during submission:

```bash
curl http://127.0.0.1:8001/jobs/JOB_ID
```

After successful execution, the example job reaches `COMPLETED`
and its result contains the squared value, 225.

### List and Filter Jobs

```bash
curl 'http://127.0.0.1:8001/jobs?limit=20&offset=0'
curl 'http://127.0.0.1:8001/jobs?job_status=COMPLETED&limit=20'
```

Supported job states are `QUEUED`, `RUNNING`, `COMPLETED`,
and `FAILED`.

### Supported Task Types

| Task | Purpose |
| --- | --- |
| example | Example numerical computation |
| sum | Numerical aggregation |
| text_analysis | Text processing and analysis |
| sleep | Controlled execution-duration workloads |
| retry_test | Retry and terminal-failure validation |
| recovery_test | Attempt-aware recovery validation |

Additional task handlers can be registered in the worker task registry.

### Inspect and Replay Failed Jobs

List dead-letter records that have not been replayed:

```bash
curl 'http://127.0.0.1:8001/dead-letters?replayed=false'
```

Retrieve an individual dead-letter record:

```bash
curl http://127.0.0.1:8001/dead-letters/DEAD_LETTER_ID
```

Replay an eligible failed job using its dead-letter identifier:

```bash
curl -X POST http://127.0.0.1:8001/dead-letters/DEAD_LETTER_ID/replay \
    -H 'Content-Type: application/json' \
    -d '{}'
```

Replay creates a new job while preserving the original failure
record and replay lineage. Duplicate replay requests are rejected.
A permanently invalid task may fail again unless its underlying
problem is corrected.

## Testing and Continuous Integration

### Run the Automated Application Test Suite

The containerized test environment uses isolated PostgreSQL and
Redis instances rather than application databases.

```bash
docker compose -f docker-compose.ci.yml up -d --wait postgres-test redis-test
docker compose -f docker-compose.ci.yml run --rm --build tests
```

The test configuration enforces:

- Unit, integration, concurrency, migration, and monitoring tests.
- Python warnings treated as errors.
- Application and worker statement and branch coverage.
- A 100% application coverage threshold.
- XML, HTML, and JUnit test reports.

Test reports are written to the dedicated CI artifact volume.

### Validate Deployment Automation

```bash
for script in scripts/*.sh; do
    bash -n "$script" || exit 1
done

python3 scripts/test-release-persistence.py
```

The deployment persistence tests validate release configuration
updates independently of the application coverage suite.

### Continuous Integration Pipeline

GitHub Actions automatically executes the test and security
validation jobs on configured repository events.

The pipeline validates deployment scripts, Prometheus configuration,
application tests, coverage requirements, and Docker image security.
Test and security reports are retained as workflow artifacts.

## Versioned Deployment and Rollback

Deployment automation operates against an existing healthy local
Docker Compose application and monitoring stack.

### Build a Versioned Release

Commit runtime source changes before building a release:

```bash
bash scripts/build-release.sh
```

The build script creates a Git-revision-tagged Docker image,
validates its revision metadata, verifies the non-root runtime
user, and checks installed Python dependencies.

### Validate the Deployment Plan

```bash
release="distributed-task-queue:git-$(git rev-parse HEAD)"
bash scripts/deploy-release.sh "$release" --check
```

Preflight validation checks the current infrastructure, candidate
release, database compatibility, and queue state. The check mode
does not modify running containers.

### Apply the Deployment

Stop submitting new jobs and allow outstanding work to finish
before applying a release.

```bash
bash scripts/deploy-release.sh "$release" --apply
```

The deployment process:

1. Validates deployment prerequisites.
2. Preserves the previous application image.
3. Recreates the API, dispatcher, and three worker replicas.
4. Verifies application health and infrastructure preservation.
5. Persists the successfully deployed release configuration.
6. Automatically restores the previous release if verification fails.

PostgreSQL, Redis, Prometheus, and Grafana are preserved during
application rollouts.

A deployment requires compatible database schemas and an idle
queue. Schema migrations are not performed by the release
deployment script.

An unsuccessful deployment returns a nonzero exit status even
when automatic rollback succeeds.

## Stopping the Platform

Stop the application and monitoring services while retaining
persistent Docker volumes:

```bash
docker compose -f docker-compose.app.yml -f docker-compose.monitoring.yml stop
```

Resume the existing containers without rebuilding their images:

```bash
docker compose -f docker-compose.app.yml -f docker-compose.monitoring.yml start
```

Do not use `docker compose down --volumes` against the application
stack unless permanent deletion of its stored data is intended.

## Platform Demonstration

### FastAPI REST API

Interactive Swagger UI documentation for asynchronous job submission,
job status retrieval, health checks, dead-letter management, and
failed-job replay.

![FastAPI Swagger UI](docs/screenshots/swagger-ui.png)

### Grafana Monitoring Dashboard

Operational visibility into service availability, job execution,
retry activity, queue backlog, dead-letter records, and HTTP metrics.

![Grafana Monitoring Dashboard](docs/screenshots/grafana-dashboard.png)

Failed jobs and dead-letter records shown in the dashboard originate
from controlled reliability and failure-recovery experiments.

### GitHub Actions Continuous Integration

Successful automated testing, coverage enforcement, deployment
validation, and Docker image security scanning for commit `8efe26f`.

![GitHub Actions CI Results](docs/screenshots/github-actions.png)

## Engineering Validation

The platform has been validated through automated tests and controlled
integration experiments.

| Validation | Verified Result |
| --- | --- |
| Application tests | 641 passed |
| Deployment persistence tests | 11 passed |
| Total automated tests | 652 |
| Application statement coverage | 100% |
| Application branch coverage | 100% |
| Concurrent worker replicas | 3 |
| Prometheus alerting rules | 8 |
| Grafana dashboard panels | 20 |
| Database records preserved during deployment tests | 51/51 |
| Infrastructure containers preserved during deployment tests | 4/4 |
| Automated deployment | Verified |
| Automatic rollback | Verified under controlled failure |
| Redis outage recovery | Verified |
| Abandoned job recovery | Verified |
| GitHub Actions checks | 2/2 passed |

Coverage measurements apply to the application and worker source code.
Deployment persistence tests are executed separately.

## Concurrency and Performance

A controlled workload of six five-second jobs was processed using
three concurrent worker replicas.

- Total observed processing time: approximately 10.34 seconds.
- Peak concurrent executions: three.
- Theoretical sequential execution time: 30 seconds.
- Estimated speedup relative to that theoretical baseline: 2.90x.

This experiment demonstrates concurrent processing under a controlled
workload rather than a general production throughput benchmark.

## Repository Structure

```text
distributed-task-queue/
├── app/
│   ├── api/             # REST API endpoints
│   ├── core/            # Configuration, Redis and metrics
│   ├── db/              # Database connectivity
│   ├── models/          # SQLAlchemy data models
│   ├── schemas/         # Request and response schemas
│   └── services/        # Dispatch, retries and recovery
├── worker/
│   ├── tasks/           # Task handlers and registry
│   ├── consumer.py      # Redis Streams consumption
│   └── executor.py      # Job execution and state transitions
├── docs/screenshots/   # Platform demonstration images
├── migrations/         # Alembic database migrations
├── monitoring/
│   ├── prometheus/      # Metrics and alerting configuration
│   └── grafana/         # Dashboard and provisioning
├── scripts/            # Deployment and rollback automation
├── tests/
│   ├── unit/           # Unit tests
│   └── integration/    # Integration and concurrency tests
├── .github/workflows/  # Continuous integration
├── Dockerfile
├── docker-compose.yml
├── docker-compose.app.yml
├── docker-compose.test.yml
├── docker-compose.ci.yml
└── docker-compose.monitoring.yml

```

## Design Considerations and Limitations

- Job delivery follows at-least-once semantics rather than
  exactly-once execution guarantees.
- Tasks involving external side effects should be idempotent.
- The platform is intended for trusted local development and
  demonstration environments; API authentication is not implemented.
- Deployment automation targets local Docker infrastructure.
- Deployment preflight requires an idle queue and compatible
  database schemas.
- Automated deployment does not perform schema migrations.
- Deployment may briefly interrupt API availability.
- Rollback was validated through controlled failure injection.
- Prometheus alerts are evaluated locally without external
  notification delivery.
- Security scanning rejects detected HIGH or CRITICAL vulnerabilities
  with available fixes; passing scans do not imply vulnerability-free
  container images.
