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

- **Live seat availability:** Public, advisory seat states evaluated with database-time
  hold expiry; transactional allocation remains authoritative.
- **Concurrency-safe reservations:** Atomic holds for 1–6 seats, using PostgreSQL
  row-level locks and constraints to prevent double booking across application instances.
- **Idempotent checkout:** Durable request keys make retries safe after lost responses.
  Checkout saves purchase prices and preserves the original hold deadline.
- **Payment microservice:** Separate financial ownership, database migrations and
  authenticated service-to-service HTTP APIs; a standalone simulator acts as the provider.
- **Fault recovery and compensation:** Durable work, reconciliation and bounded retries
  recover interrupted operations. Late payment success triggers a refund when seats
  can no longer be confirmed; unresolved outcomes block new attempts.
- **Customer cancellation:** Whole-booking cancellation before event start releases all
  seats atomically and requests a recoverable full refund; purchase history is retained.
- **Authentication and authorization:** Shared sessions, CSRF protection and owner-only
  access to holds, checkouts and cursor-paginated booking history.
- **Concurrency and failure testing:** Integration tests cover allocation races,
  duplicate requests, timeouts, lost responses, restarts, refunds and database upgrades.

A browser client, Kafka/outbox and
cloud deployment remain future work. Payments are simulated; no real charges are made.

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

Booking owns catalog, identity, inventory and confirmation. Payment owns attempts,
provider integration and refunds. Each service has its own executable, image and
migrations. Durable commands and polling coordinate recovery across services;
network calls run outside database mutation transactions.
See the [booking workflow](docs/workflow.md).

## Quick start

Install Docker Desktop (Linux containers) and PowerShell. Docker builds everything;
no local Java or Maven installation is needed. From the repository root, with
Docker running and internet access for the first build:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile app up --build --detach --wait
./.github/scripts/checkout-smoke.ps1
```

The last command tests login, a two-seat hold, checkout and payment confirmation.
Expected output starts with `Checkout smoke passed`. It permanently books two
demo seats. On later runs, add `-SeatOffset 2` or `-SeatOffset 4` to the smoke
command to use another unbooked pair.

Browse the [event catalog](http://localhost:8080/api/v1/events). The local demo
includes one concert, six seats and users `alice`/`bob` with password
`demo-password`. Example credentials and HTTP cookies are for local use.

Stop with `docker compose --profile app down`; stored data is preserved.
Existing V5 installations need the [legacy cutover](scripts/README.md#legacy-v5-cutover).

## Documentation

| Guide | Contents |
| --- | --- |
| [API](docs/api.md) | Customer and internal endpoints, authentication and errors |
| [Workflow](docs/workflow.md) | Booking flow, payment retries and recovery |
| [Code map](docs/code-map.md) | Main source locations and responsibilities |

### Testing and validation

[CI](.github/workflows/ci.yml) builds all services, runs PostgreSQL integration tests
and checks the container stack through a full checkout. Tests launch separate
payment/provider processes to exercise HTTP failures and recovery.

To run the full suite locally, install JDK 25, set `JAVA_HOME` and keep Docker running:

```powershell
.\mvnw.cmd clean verify
```

On Linux/macOS, use `./mvnw clean verify`. Tests use disposable databases and preserve
Compose data.
