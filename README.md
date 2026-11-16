# Distributed Ticket Booking System

A Java/Spring Boot backend for assigned-seat booking with concurrency-safe holds,
idempotent checkout and recoverable payments. Booking, Payment, Inventory and a
provider simulator run independently with their own databases.

## Capabilities

- Atomic holds for 1–6 seats, capped at five minutes/event start; database locking
  prevents double booking across instances.
- Checkout with saved prices, stable retry keys and lost-response recovery.
- Asynchronous payment reconciliation and compensating refunds.
- Whole-booking cancellation, immediate seat release and recoverable full refunds.
- Session authentication, CSRF protection and owner-only booking history.
- Kafka Catalog publication with frozen snapshots, Inventory readiness, durable
  outboxes, deduplication and quarantine.

Payments are simulated. Booking still owns live allocation and HTTP checkout;
Kafka purchase orchestration, Inventory allocation, Reporting and deployment are planned.

## Architecture

M4 target architecture; each service owns its database. Migration is in progress.

```mermaid
flowchart LR
    C[Customer] -->|HTTP| B["Booking: customer APIs and durable saga"]
    B <-->|Commands and results| K[Kafka]
    K <--> I["Inventory: holds and allocation"]
    K <--> P["Payment: financial state"]
    P <-->|HTTP| S[Provider simulator]
    K --> R["Reporting: independent projections"]
    B --> BDB[(Booking DB)]
    I --> IDB[(Inventory DB)]
    P --> PDB[(Payment DB)]
    S --> SDB[(Provider DB)]
    R --> RDB[(Reporting DB)]
```

See [system design](docs/SYSTEM_DESIGN.md) for current behavior and target message sequences.

Java 25, Spring Boot/Security/Session JDBC, PostgreSQL, Spring JDBC and Flyway.
Docker Compose runs the local stack; JUnit/Testcontainers and GitHub Actions verify it.

## Quick start

Requires Docker Desktop with Linux containers and PowerShell 7. From the repository root:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile app up --build --detach --wait
./.github/scripts/checkout-smoke.ps1
```

For an existing `.env`, add missing settings from `.env.example` first.
Browse the [event catalog](http://localhost:8080/api/v1/events). Demo: one concert,
six seats, users `alice`/`bob`, password `demo-password`.

The smoke test books two seats; use `-SeatOffset 2` or `-SeatOffset 4` on later runs.
Stop with `docker compose --profile app down`; stored data is preserved.

## Verification

With JDK 25, `JAVA_HOME` set and Docker running, run `.\mvnw.cmd clean verify`
(Linux/macOS: `./mvnw clean verify`). Tests use disposable databases and real
PostgreSQL/Kafka, exercising races, retries, restarts, migrations and independent
service processes. Compose data is preserved.
[CI](.github/workflows/ci.yml) also runs container smoke and Kafka ACL checks.

## Documentation

- [System design](docs/SYSTEM_DESIGN.md): ownership, workflows, Kafka delivery and recovery.
- [API reference](docs/api.md): endpoints, authentication and errors.
