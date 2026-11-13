# Distributed Ticket Booking System

Booking, payment and the provider simulator are independently runnable applications
with privately owned databases and migrations. Payment owns attempts, provider
integration and financial recovery; booking owns checkout/inventory/confirmation.
See [the architecture decision](docs/architecture/decisions/0006-separate-payment-service.md)
and [local service verification](docs/development/payment-service-verification.md).
All application code lives under services/. The root POM coordinates builds only;
each service retains its own POM, Dockerfile and executable. See the
[structure and dependency guide](docs/architecture/service-structure.md).

In development: Java/Spring Boot ticket booking backend with PostgreSQL,
concurrency-safe reservations, idempotent checkout, payment recovery and Kafka.

## Current capabilities

Read-only event catalog over PostgreSQL, plus application startup, Flyway
migrations, DB-aware readiness, request IDs, Docker packaging and CI configuration.
Username/password authentication uses PostgreSQL-backed accounts and shared sessions.
Authenticated holds support atomic allocation of 1–6 assigned seats, database-time
expiry, owner-scoped retrieval/release and durable successful-request idempotency.
Catalog tables describe definitions; booking tables own live seat pointers and hold
membership. Owner-only checkout snapshots server prices and supports sequential
payment attempts after confirmed decline, durable payment reconciliation,
late-success refunds and permanent confirmed-seat ownership. Booking coordinates
through authenticated HTTP with payment; payment alone contacts the separate
provider simulator. Both boundaries recover durable work after failure.
Owner-only booking details and cursor-paginated history expose confirmed purchases
with saved checkout prices. Kafka, customer cancellation, live availability and
the client remain future work.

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
# Set POSTGRES_PASSWORD, PAYMENT_DB_PASSWORD and BOOKING_PAYMENT_TOKEN in .env.
docker compose --profile app up --build --detach --wait
Invoke-RestMethod http://localhost:8080/actuator/health/readiness
```

Expected response: `status: UP`. Readiness includes PostgreSQL; liveness is
`/actuator/health/liveness`. Only health/info management endpoints are exposed.
Compose loads `.env` and supplies runtime credentials; secrets are not in images.
Compose enables the `demo` profile: one synthetic concert and six assigned seats.
It also creates synthetic users `alice` and `bob`, both with password `demo-password`.
This profile permits loopback HTTP cookies; use HTTPS and secure cookies outside local demos.
The app profile runs six containers: booking :8080, payment :8082, provider :8081
and three PostgreSQL databases. BOOKING_PAYMENT_TOKEN authenticates booking to
payment; SIMULATOR_TOKEN authenticates payment to provider. Fault controls are
disabled by default. Internal APIs reject customer cookies without service
credentials. Existing V5 users must follow the
[verified cutover](docs/development/checkout-recovery.md) before starting booking;
the migration refuses to erase unverified legacy payments.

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

## Booking details and history API

After login, use the same authenticated `$browser` session:

```powershell
$api = 'http://localhost:8080/api/v1'
$page = Invoke-RestMethod "$api/bookings?limit=20" -WebSession $browser
$page.items
if ($page.nextCursor) {
    $next = Invoke-RestMethod "$api/bookings?limit=20&cursor=$($page.nextCursor)" -WebSession $browser
}
if ($page.items.Count -gt 0) {
    Invoke-RestMethod "$api/bookings/$($page.items[0].id)" -WebSession $browser
}
```

Both routes return only the signed-in customer's confirmed bookings and use
`Cache-Control: no-store`. Detail contains `id`, `checkoutId`, `holdId`,
`confirmedAt`, `status` (`CONFIRMED`), `event` (`id`, `title`, `venue`, `startsAt`),
`amountMinor`, `currency` and `seats` (`seatId`, `label`, `priceMinor`). Seats are
ordered by current label, then ID. Prices and total come from the immutable
checkout snapshot, in SGD cents; event metadata and seat labels come from the
current catalog and are not historical snapshots.

History returns `{items, nextCursor}`. Each item contains `id`, `confirmedAt`,
`status`, `event`, `amountMinor`, `currency` and `seatCount`. The limit defaults to
20 and must be 1–100. Order is `confirmed_at DESC, id DESC`; pass `nextCursor`
unchanged to continue after the last returned booking. A null cursor means the
end; an empty history has `items: []` and `nextCursor: null`. No total count is
computed. A client can append results for Load more or replace its current page.

Each request uses a consistent read-only database snapshot. Separate requests do
not share a frozen snapshot: newly committed records before the cursor boundary
can appear on subsequent pages. Newer records require refreshing the first page.
Cursors are opaque versioned positions, not credentials; every query still checks
the session owner. Missing or another customer's booking returns the same 404.
Missing authentication returns 401; malformed IDs, cursors or limits return 400
Problem Details. These GETs need no CSRF header or idempotency key. Pending,
declined and refund-recovery checkouts are not booking history; use checkout GET.
Customer cancellation and live seat availability remain separate future work.

## Checkout API

With an active `$hold` and the same authenticated `$browser`/CSRF `$headers`:

```powershell
$checkoutHeaders = $headers.Clone()
$checkoutHeaders['Idempotency-Key'] = [guid]::NewGuid().ToString()
$checkoutBody = @{ holdId = $hold.id } | ConvertTo-Json
$checkout = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $browser `
    -Headers $checkoutHeaders -ContentType 'application/json' -Body $checkoutBody
Invoke-RestMethod "$api/checkouts/$($checkout.id)" -WebSession $browser
# Repeat the same POST/key/body after a lost response; never invent a new payment ID.
```

Create the hold again if the preceding reservation example released it. Checkout
saves per-seat SGD prices once; holding a seat does not lock its price. Creation
returns before payment is resolved. Poll checkout GET for PAYMENT_PENDING,
CONFIRMED, DECLINED, EXPIRED, REFUND_PENDING, REFUNDED or ACTION_REQUIRED.

Only after GET reports a confirmed DECLINED attempt, while the original hold is
still active, request another attempt:

```powershell
$retryHeaders = $headers.Clone()
$retryHeaders['Idempotency-Key'] = [guid]::NewGuid().ToString()
$checkout = Invoke-RestMethod "$api/checkouts/$($checkout.id)" -WebSession $browser
$retryBody = @{ previousPaymentId = $checkout.paymentRequest.paymentId } | ConvertTo-Json
Invoke-RestMethod "$api/checkouts/$($checkout.id)/payment-attempts" -Method Post `
    -WebSession $browser -Headers $retryHeaders -ContentType 'application/json' -Body $retryBody
```

Use a refreshed checkout response to identify its current declined attempt. A new
retry returns 202 with a durable request ID/Location, or 200 for replay. Payment
assigns its financial ID asynchronously; checkout.paymentRequest exposes it once
known, plus observation time/version. A new attempt gets a new payment ID;
network retries reuse existing booking command/payment IDs.
Concurrent requests targeting one decline converge. Unknown outcomes block new
attempts, and retries never extend expiry. Confirmation after deadline is refused
and successful payment is refunded. Confirmed seats remain booked after expiry;
hold release then returns 409. See the [checkout contract](docs/development/checkout-scope.md),
[payment-service decision](docs/architecture/decisions/0006-separate-payment-service.md)
and [recovery runbook](docs/development/checkout-recovery.md).

## Run Java locally

```powershell
docker compose up --detach --wait postgres
docker compose --profile app up --build --detach --wait payment simulator
$env:DB_URL = 'jdbc:postgresql://localhost:5432/ticket_booking'
$env:DB_USER = 'ticket_booking'
$env:DB_PASSWORD = 'your-password-from-.env'
$env:SPRING_PROFILES_ACTIVE = 'demo' # Optional synthetic catalog data
$env:PAYMENT_URL = 'http://localhost:8082'
$env:BOOKING_PAYMENT_TOKEN = 'your-booking-payment-token-from-.env'
.\mvnw.cmd -f services/booking/pom.xml spring-boot:run
```

Change the DB variables if you change the database/user/port in `.env`. Spring
itself does not load Compose's `.env`. Stop the Java process before starting the
containerized app, since both use port 8080. On Linux/macOS use `./mvnw` and
`export` for the environment variables. Run `chmod +x mvnw` if necessary.

## Verification

```powershell
.\mvnw.cmd test                 # Unit tests; no Docker
.\mvnw.cmd clean verify        # Builds all services in test order; Docker required
.\mvnw.cmd clean verify -Dreservation.benchmark=true # Also the opt-in two-instance baseline
.\mvnw.cmd package -DskipTests   # Builds all three executable JARs
docker compose config --quiet
```

Testcontainers uses separate disposable PostgreSQL databases, never Compose data.
Service tests launch independent JAR processes over HTTP, without adding service
implementation classes to booking. Tests check migrations and real HTTP readiness. They fail
if Docker is unavailable rather than silently skip. First-time resolution needs
internet; cached unit tests support `mvnw.cmd -o test`.

GitHub Actions builds all three artifacts, verifies tests, validates Compose and smoke-tests
the stack. The merged reservation increment has passing hosted CI for its earlier
layout and behavior. Checkout and separate-service changes have local verification;
their hosted CI is pending publication of a pull request. The workflow runs on pull
requests and pushes to main. Normal CI excludes the opt-in contention baseline.

The local suite includes shared/revoked sessions, atomic multi-seat allocation,
owner-scoped replay, contention, sequential payment attempts, lost-response/restart
recovery, refunds and expiry/replacement races. Container smoke verifies scheduled
checkout confirmation through separate payment and provider processes. Normal CI skips only
the opt-in reservation measurement. These are bounded experiments, not a general
capacity claim; see the dated reports for exact results and tested revisions.

Commands, tested revisions, results and limitations are in the
[foundation](docs/development/foundation-verification.md),
[authentication](docs/development/authentication-verification.md),
[reservation](docs/development/reservations-verification.md) and
[earlier checkout](docs/development/checkout-verification.md) and
[payment service](docs/development/payment-service-verification.md) verification reports.
The [structure refactor report](docs/development/service-structure-verification.md)
records the latest layout/layering regression checks.
The [CI networking report](docs/development/ci-build-networking.md) records hosted
build failures and the verified resolver fix.

## Layout

```text
pom.xml                   Build aggregator; no application dependencies
mvnw, mvnw.cmd, .mvn/      Shared build tooling
services/
  booking/                Customer-facing booking application
    pom.xml, Dockerfile
    src/main/java/        Auth, catalog, booking and integrations/payment
    src/main/resources/   Booking config, migrations and demo seed
    src/test/java/        Unit and black-box service integration tests
  payment/                Financial authority and integrations/provider
    pom.xml, Dockerfile
    src/                  Payment policy, SQL repository, API and migrations
    ops/                  Reviewed legacy financial import SQL
  payment-simulator/      Independent external-provider stand-in
    pom.xml, Dockerfile
    src/                  Provider HTTP server and ledger migrations
docs/                     Architecture, contracts, reports and runbooks
scripts/                  Reviewed existing-V5 cutover helper
.github/                  CI and container smoke helper
compose.yml               Three applications and three owned databases
```

Catalog and authentication provide reads/session identity. Booking implements holds,
checkout and permanent allocation. Booking's integrations/payment package contains
its outbound HTTP adapter and coordination worker. Booking-owned PaymentCommand
and PaymentObservation records keep application policy independent of that adapter.
PaymentService owns financial decisions/transactions; PaymentRepository owns SQL.
Payment's integrations/provider package contains only the provider HTTP adapter.
Notification remains a package placeholder.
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
