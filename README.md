# Distributed Ticket Booking System

In development: Java/Spring Boot ticket booking backend with PostgreSQL,
concurrency-safe reservations, idempotent checkout, payment recovery and Kafka.

## Current capabilities

Read-only event catalog over PostgreSQL, plus application startup, Flyway
migrations, DB-aware readiness, request IDs, Docker packaging and CI configuration.
Username/password authentication uses PostgreSQL-backed accounts and shared sessions.
Authenticated holds support atomic allocation of 1–6 assigned seats, database-time
expiry, owner-scoped retrieval/release and durable successful-request idempotency.
Catalog tables describe definitions; booking tables own live seat pointers and hold
membership. Checkout, confirmed bookings, payment recovery and Kafka remain future work.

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
Compose enables the `demo` profile: one synthetic concert and six assigned seats.
It also creates synthetic users `alice` and `bob`, both with password `demo-password`.
This profile permits loopback HTTP cookies; use HTTPS and secure cookies outside local demos.

## Authentication API

Use one web session so requests share cookies. Login accepts form fields and returns JSON:

```powershell
$base = 'http://localhost:8080/api/v1/auth'
$csrf = Invoke-RestMethod "$base/csrf" -SessionVariable browser
$headers = @{ $csrf.headerName = $csrf.token }
Invoke-RestMethod "$base/login" -Method Post -WebSession $browser -Headers $headers `
    -ContentType 'application/x-www-form-urlencoded' `
    -Body @{ username = 'alice'; password = 'demo-password' }
Invoke-RestMethod "$base/me" -WebSession $browser
# Login changes the session ID and clears the previous CSRF token.
$csrf = Invoke-RestMethod "$base/csrf" -WebSession $browser
$headers = @{ $csrf.headerName = $csrf.token }
Invoke-RestMethod "$base/logout" -Method Post -WebSession $browser -Headers $headers
```

`me` returns only `{id, username}`. Invalid credentials return a generic 401;
missing/invalid CSRF on login/logout returns 403. Logout returns 204 and invalidates
the current session. Sessions expire after 30 idle minutes; catalog reads stay public.
Default startup has no demo users. Registration and password reset are not implemented.
See [authentication contract and limitations](docs/development/authentication-scope.md).

## Catalog API

```powershell
Invoke-RestMethod http://localhost:8080/api/v1/events
$eventId = '00000000-0000-0000-0000-000000000001'
Invoke-RestMethod "http://localhost:8080/api/v1/events/$eventId"
Invoke-RestMethod "http://localhost:8080/api/v1/events/$eventId/seats"
```

Each event entry represents one performance. Event listing supports `limit`
(1-100, default 20) and `offset` (0-10000, default 0), ordered by start time and ID.
Seats are ordered by label and ID. A seat contains `id`, `label` and `priceMinor`;
10000 means S$100.00. Currency is SGD on the event. Timestamps represent instants
and are returned in UTC. These reads take no explicit row locks.

Unknown event IDs return 404. Malformed IDs and invalid pagination return 400,
using Problem Details JSON. An existing event with no seats returns `[]`.
The seat response describes the layout and price, **not reservation availability**.

Demo data uses a repeatable migration under `db/demo`, enabled only with profile
`demo`. Default startup creates tables without synthetic data. The seed inserts
missing rows without updating or deleting existing ones. Catalog writes/admin
APIs and searching are not implemented.

## Reservation API

After logging in (before logout), use the same `$browser` and fresh `$headers`:

```powershell
$api = 'http://localhost:8080/api/v1'
$eventId = '00000000-0000-0000-0000-000000000001'
$seats = Invoke-RestMethod "$api/events/$eventId/seats"
$holdHeaders = $headers.Clone()
$holdHeaders['Idempotency-Key'] = [guid]::NewGuid().ToString()
$body = @{ occurrenceId = $eventId; seatIds = @($seats[0].id, $seats[1].id) } | ConvertTo-Json
$hold = Invoke-RestMethod "$api/holds" -Method Post -WebSession $browser `
    -Headers $holdHeaders -ContentType 'application/json' -Body $body
Invoke-RestMethod "$api/holds/$($hold.id)" -WebSession $browser
# A lost response can be retried using the same key and body: it returns this hold.
Invoke-RestMethod "$api/holds" -Method Post -WebSession $browser `
    -Headers $holdHeaders -ContentType 'application/json' -Body $body
Invoke-RestMethod "$api/holds/$($hold.id)" -Method Delete -WebSession $browser -Headers $headers
```

Holds contain 1–6 distinct seats from one performance and last at most five minutes,
bounded by event start. PostgreSQL atomically allocates all seats or none. Expired
holds are immediately reclaimable without a cleanup worker. Another user's hold
returns 404. Release is repeatable and cannot clear replacement ownership.

Successful idempotency keys are scoped to the authenticated account and retained
with their holds. Reordered input replays; different seats/occurrence return 409.
An expired/released replay returns the original terminal hold, never a fresh one.
Occupied seats return 409; recognized transient database contention returns 503
with Retry-After. Retry uncertain responses with the same key and bounded backoff.
See the [full reservation contract](docs/development/reservations-scope.md) and
[allocation decision](docs/architecture/decisions/0004-reservation-allocation.md).

## Run Java locally

```powershell
docker compose up --detach --wait postgres
$env:DB_URL = 'jdbc:postgresql://localhost:5432/ticket_booking'
$env:DB_USER = 'ticket_booking'
$env:DB_PASSWORD = 'your-password-from-.env'
$env:SPRING_PROFILES_ACTIVE = 'demo' # Optional synthetic catalog data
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
.\mvnw.cmd verify -Dreservation.benchmark=true # Also the opt-in two-instance baseline
.\mvnw.cmd package -DskipTests   # Executable JAR build only
docker compose config --quiet
```

Testcontainers uses a separate disposable PostgreSQL database, never the Compose
database. Integration tests check migrations and real HTTP readiness. They fail
if Docker is unavailable rather than silently skip. First-time resolution needs
internet; cached unit tests support `mvnw.cmd -o test`.

GitHub Actions is configured to verify tests, validate Compose, build the image
and smoke-test the stack. Foundation/catalog CI passed on PR #4 and authentication
CI passed on PR #5. Reservation CI remains pending submission.
Local verification passed on 9 November 2026: two unit tests, six PostgreSQL
integration tests, executable packaging, Compose validation, image build and healthy
app/database startup. HTTP readiness returned 200/UP; runtime UID was 10001.
Docker Desktop was already installed; starting its engine enabled these checks.

Authentication verification on 10 November 2026 passed 2 unit and 12 PostgreSQL
integration tests, including two app instances sharing/revoking a session. Compose
validation, final image build/start and HTTP login/logout smoke checks also passed.
See [verification evidence and local tooling details](docs/development/authentication-verification.md).

Reservation checks and reproducible contention measurements are recorded in
[reservation verification](docs/development/reservations-verification.md).

## Layout

```text
.github/                  CI workflows
.mvn/                     Maven wrapper configuration
src/main/java/com/danven/ticketbooking/
  catalog/                Event metadata and seat layouts
  auth/                   Account lookup, session identity and security rules
  booking/                Reservations, inventory and bookings
  payment/                Payment adapter and reconciliation
  notification/           Confirmation processing
  platform/web/           Request correlation
src/main/resources/
  application.yml         Runtime and health configuration
  db/migration/           Versioned Flyway SQL
  db/demo/                Opt-in synthetic catalog seed
src/test/java/            Unit tests and database integration tests
docs/architecture/        Decisions and ownership
docs/development/         Increment scope and acceptance checks
compose.yml               Local database and optional app
Dockerfile                Build and non-root runtime image
```

Catalog and authentication provide reads/session identity. Booking implements holds
and inventory transactions; payment and notification remain package placeholders.
Create new migrations for schema changes; do not modify applied migrations.
See [foundation decision](docs/architecture/decisions/0001-foundation.md) and
[scope](docs/development/foundation-scope.md).
See [catalog scope](docs/development/catalog-scope.md) and
[authentication scope](docs/development/authentication-scope.md).

## Local operations

```powershell
docker compose --profile app ps
docker compose --profile app logs --follow app
docker compose --profile app down
```

`down` preserves database storage. `down --volumes` permanently deletes local data;
use it only for an intentional reset. Changing `.env` credentials does not update
credentials inside an already initialized database.

Ports bind to loopback. This is local infrastructure, without production account management,
TLS, backups or high availability. No cloud provisioning, image publishing or
deployment is configured. The application handles graceful shutdown and bounds
its database connection pool.
