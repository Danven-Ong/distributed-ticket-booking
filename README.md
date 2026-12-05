# Distributed Ticket Booking System

A Java/Spring Boot backend for assigned-seat booking with concurrency-safe holds,
idempotent checkout and recoverable payments. Booking, Payment, Inventory, Reporting
and a provider simulator run independently with their own databases.

## Capabilities

- Atomic holds for 1–6 seats, capped at five minutes/event start; database locking
  prevents double booking across instances.
- Checkout with saved prices, stable retry keys and lost-response recovery.
- Asynchronous payment reconciliation and compensating refunds.
- Whole-booking cancellation with Inventory-confirmed release and recoverable full refunds.
- Session authentication, CSRF protection and owner-only booking history.
- Kafka Catalog publication, asynchronous holds and allocation decisions, with
  frozen snapshots, readiness, durable outboxes, deduplication and quarantine;
  bounded retention of sent messages and receipts without weakening deduplication, and
  operator replay of quarantined messages through the live path, even after Kafka expiry;
  per-stream parking, so one blocked aggregate never stalls unrelated work on its partition;
  consumers never pick a start position themselves, so lost or deleted positions are refused
  and reported instead of silently skipped.
- Independent Reporting projections: Booking and Payment facts applied by version,
  so duplicates and late older versions never overwrite newer state; a token-protected
  occurrence report with per-source freshness and an offline rebuild from Kafka.

Payments are simulated. Booking coordinates Inventory and Payment over Kafka;
Payment reconciles with the provider over HTTP. Cloud deployment is planned.

## Architecture

Each service owns its database. Nothing depends on Reporting, so its downtime never blocks checkout.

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

Requires Docker Desktop with Linux containers and PowerShell 7. For a fresh stack,
from the repository root:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile app up --build --detach --wait
./scripts/m4-cutover/inventory-cutover.ps1 -Mode Activate -Quiesced `
  -BookingContainer (docker compose ps -q postgres) `
  -InventoryContainer (docker compose ps -q inventory-db)
# Set these environment variables to the matching values chosen in .env.
$env:CATALOG_OPERATOR_TOKEN = 'replace-catalog-operator-token'
$env:INVENTORY_READ_TOKEN = 'replace-inventory-read-token'
$env:REPORTING_READ_TOKEN = 'replace-reporting-read-token'
./.github/scripts/catalog-smoke.ps1
./.github/scripts/checkout-smoke.ps1
Invoke-RestMethod http://localhost:8084/api/v1/reports/occurrences `
  -Headers @{ Authorization = "Bearer $env:REPORTING_READ_TOKEN" }
```

For an existing `.env`, add missing settings from `.env.example` first. Data created
before Inventory owned allocation needs the one-time
[Inventory cutover](scripts/README.md#inventory-ownership-cutover) instead of activation.
Browse the [event catalog](http://localhost:8080/api/v1/events). Demo: one concert,
six seats, users `alice`/`bob`, password `demo-password`.

Add `-CancelAfterPurchase` to exercise Inventory release and the full refund flow.
The smoke test otherwise books two seats; use `-SeatOffset 2` or `-SeatOffset 4` on later runs.
Stop with `docker compose --profile app down`; stored data is preserved.

## Verification

With JDK 25, Node.js 24, PowerShell 7, `JAVA_HOME` set and Docker running, run `.\mvnw.cmd clean verify`
(Linux/macOS: `./mvnw clean verify`). Tests use disposable databases and real
PostgreSQL/Kafka, exercising races, retries, restarts, migrations and independent
service processes. Compose data is preserved. After it,
`.\mvnw.cmd -Psystem-tests -pl system-tests verify` runs the black-box system tests
(about 5 minutes) and `-Pacceptance` the timed failure scenarios (about 16 minutes);
see [testing](docs/SYSTEM_DESIGN.md#testing).
[CI](.github/workflows/ci.yml) also runs the system tests, container smoke and Kafka ACL checks.

## Documentation

- [System design](docs/SYSTEM_DESIGN.md): ownership, workflows, Kafka delivery and recovery.
- [API reference](docs/api.md): endpoints, authentication and errors.
