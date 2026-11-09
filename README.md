# Distributed Ticket Booking System

In development: Java/Spring Boot ticket booking backend with PostgreSQL,
concurrency-safe reservations, idempotent checkout, payment recovery and Kafka.

## Current capabilities

Development foundation: application startup, Flyway module schemas, DB-aware
readiness, request IDs, Docker packaging and CI configuration. Domain tables,
event APIs, reservations, checkout, authorization and Kafka processing are planned.

## Prerequisites

- JDK 25, with `JAVA_HOME` set to its installation directory.
- Docker Desktop running Linux containers, with Docker Compose v2.
- Internet access for initial dependencies and container images.

Maven Wrapper is included; a global Maven installation is unnecessary.
Baseline: Spring Boot 4.1.2, Java 25, Maven 3.10.0, PostgreSQL 18.6.

## Start the container stack

In PowerShell, from this repository:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
# Edit .env and choose POSTGRES_PASSWORD before starting.
docker compose --profile app up --build --detach --wait
Invoke-RestMethod http://localhost:8080/actuator/health/readiness
```

Expected response: `status: UP`. Readiness includes PostgreSQL; liveness is
`/actuator/health/liveness`. Only health/info management endpoints are exposed.
Compose loads `.env` and supplies runtime credentials; secrets are not in images.

## Run Java locally

```powershell
docker compose up --detach --wait postgres
$env:DB_URL = 'jdbc:postgresql://localhost:5432/ticket_booking'
$env:DB_USER = 'ticket_booking'
$env:DB_PASSWORD = 'your-password-from-.env'
.\mvnw.cmd spring-boot:run
```

Change the DB variables if you change the database/user/port in `.env`. Spring
itself does not load Compose's `.env`. Stop the Java process before starting the
containerized app, since both use port 8080. On Linux/macOS use `./mvnw` and
`export` for the environment variables. Run `chmod +x mvnw` if necessary.

## Verification

```powershell
.\mvnw.cmd test                 # Unit tests; no Docker
.\mvnw.cmd verify               # Also PostgreSQL integration tests; Docker required
.\mvnw.cmd package -DskipTests   # Executable JAR build only
docker compose config --quiet
```

Testcontainers uses a separate disposable PostgreSQL database, never the Compose
database. Integration tests check migrations and real HTTP readiness. They fail
if Docker is unavailable rather than silently skip. First-time resolution needs
internet; cached unit tests support `mvnw.cmd -o test`.

GitHub Actions is configured to verify tests, validate Compose, build the image
and smoke-test the stack. No GitHub workflow has run yet.
Local verification passed on 9 November 2026: two unit tests, one PostgreSQL
integration test, executable packaging, Compose validation, image build and healthy
app/database startup. HTTP readiness returned 200/UP; runtime UID was 10001.
Docker Desktop was already installed; starting its engine enabled these checks.

## Layout

```text
.github/                  CI and Dependabot
.mvn/                     Maven wrapper configuration
src/main/java/com/danven/ticketbooking/
  catalog/                Event metadata and seat layouts
  booking/                Reservations, inventory and bookings
  payment/                Payment adapter and reconciliation
  notification/           Confirmation processing
  platform/web/           Request correlation
src/main/resources/
  application.yml         Runtime and health configuration
  db/migration/           Versioned Flyway SQL
src/test/java/            Unit tests and database integration tests
docs/architecture/        Decisions and ownership
docs/development/         Increment scope and acceptance checks
compose.yml               Local database and optional app
Dockerfile                Build and non-root runtime image
```

Modules contain ownership descriptions; business features will follow.
Create new migrations for schema changes; do not modify applied migrations.
See [foundation decision](docs/architecture/decisions/0001-foundation.md) and
[scope](docs/development/foundation-scope.md).

## Local operations

```powershell
docker compose --profile app ps
docker compose --profile app logs --follow app
docker compose --profile app down
```

`down` preserves database storage. `down --volumes` permanently deletes local data;
use it only for an intentional reset. Changing `.env` credentials does not update
credentials inside an already initialized database.

Ports bind to loopback. This is local infrastructure, without customer identity,
TLS, backups or high availability. No cloud provisioning, image publishing or
deployment is configured. The application handles graceful shutdown and bounds
its database connection pool.
