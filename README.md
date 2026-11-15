# Distributed Ticket Booking System

A Java/Spring Boot backend for assigned-seat ticket booking, built around
concurrency control, idempotent REST APIs and recoverable payments. Booking,
payment and a provider simulator run as separate services with their own databases.

## Contents

- [Technology choices](#technology-choices)
- [Implemented capabilities](#implemented-capabilities)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [Documentation](#documentation)

## Technology choices

| Technology | Purpose |
| --- | --- |
| Java 25 + Spring Boot | Backend services and REST APIs |
| Spring Security + Spring Session JDBC | Session authentication, CSRF protection and shared database-backed sessions |
| PostgreSQL + Spring JDBC | SQL transactions, row-level locking, constraints and durable application state |
| Flyway | Versioned database migrations owned by each service |
| Docker + Docker Compose | Containerized services and local stack startup |
| JUnit + Testcontainers | Unit and integration tests using real PostgreSQL |
| GitHub Actions + Maven Wrapper | Automated builds, tests and container smoke checks |
| Spring Boot Actuator | Database-aware readiness and liveness probes |

## Implemented capabilities

- **Live seat availability:** Advisory seat states with database-time hold expiry;
  transactional allocation remains authoritative.
- **Concurrency-safe reservations:** Atomic 1–6 seat holds with PostgreSQL row-level
  locking and constraints to prevent double booking across application instances.
- **Idempotent checkout:** Durable request keys, lost-response recovery, saved prices
  and unchanged hold deadlines.
- **Payment microservice:** Separate financial ownership, database migrations and
  authenticated service-to-service HTTP APIs.
- **Fault recovery and compensation:** Durable commands, reconciliation and bounded
  retries recover interrupted payments; successful payments are refunded when booking confirmation is no longer possible.
- **Customer cancellation:** Whole-booking cancellation, atomic inventory release,
  recoverable full refunds and retained purchase history.
- **Authentication and authorization:** Shared database-backed sessions, CSRF
  protection and owner-only access with cursor-paginated booking history.
- **Concurrency and failure testing:** PostgreSQL integration tests cover allocation
  races, duplicate requests, timeouts, lost responses, restarts and database upgrades.

Payments are simulated. Browser client, Kafka/outbox and cloud deployment are planned.

## Architecture

```mermaid
flowchart LR
    Customer[Customer API client] --> Booking[Booking service]
    Booking -->|Authenticated HTTP| Payment[Payment service]
    Payment -->|Authenticated HTTP| Provider[Provider simulator]
    Booking --> BookingDB[(Booking PostgreSQL)]
    Payment --> PaymentDB[(Payment PostgreSQL)]
    Provider --> ProviderDB[(Provider PostgreSQL)]
```

Booking owns catalog, identity, inventory and bookings. Payment owns financial
processing and refunds. Services have separate builds, container images, databases
and migrations. Durable commands and scheduled polling coordinate recovery, with
HTTP calls outside inventory transactions. See the [workflow](docs/workflow.md).

## Quick start

Requires Docker Desktop (Linux containers) and PowerShell. With Docker running,
run from the repository root:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile app up --build --detach --wait
./.github/scripts/checkout-smoke.ps1
```

The smoke test covers login through confirmation and books two demo seats.
For later runs, add `-SeatOffset 2` or `-SeatOffset 4` to use another pair.

Browse the [event catalog](http://localhost:8080/api/v1/events). The local demo
includes one concert, six seats and users `alice`/`bob` with password
`demo-password`.

Stop with `docker compose --profile app down`; stored data is preserved.

## Documentation

| Guide | Contents |
| --- | --- |
| [API](docs/api.md) | Customer and internal endpoints, authentication and errors |
| [Workflow](docs/workflow.md) | Booking flow, payment retries and recovery |
| [Code map](docs/code-map.md) | Main source locations and responsibilities |

### Testing and validation

[CI](.github/workflows/ci.yml) builds all services and runs PostgreSQL integration
and container smoke tests, including payment/provider HTTP failures and recovery.

To run the full suite locally, install JDK 25, set `JAVA_HOME` and keep Docker running:

```powershell
.\mvnw.cmd clean verify
```

On Linux/macOS, use `./mvnw clean verify`. Tests use disposable databases and preserve
Compose data.
