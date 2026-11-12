# Reservation verification

## Final PR and CI outcome

PR [#6](https://github.com/Danven-Ong/distributed-ticket-booking/pull/6) is merged
as bdfceb7. Feature head a2d569b passed
[CI run 43052219590](https://github.com/Danven-Ong/distributed-ticket-booking/actions/runs/43052219590):
Java/PostgreSQL tests, Compose validation, DNS preflight, container build/start/smoke,
artifacts and cleanup. Normal CI excludes the opt-in baseline. The observations
below describe the original local verification; their uncommitted status is
historical. This outcome adds no new test execution or merge-commit test claim.

## Original local verification

11 November 2026, Asia/Singapore. Local uncommitted reservation increment on
feat/reservations, based on main 3c0d8b3. Java 25.0.5, Spring Boot 4.1.2,
Maven 3.10.0, PostgreSQL 18.6-alpine; Windows host and Docker Desktop Linux engine
29.9.1 reporting 16 CPUs and 7,677,874,176 bytes of memory.

## Observed results

| Check | Result |
| --- | --- |
| Full offline Maven verify with reservation.benchmark=true | BUILD SUCCESS; 2 unit + 26 PostgreSQL integration tests; zero failures/errors/skips |
| Reservation suite | 14 tests, including the opt-in baseline |
| Healthy one-seat contention, two instances | 12 concurrent requests: one 201, eleven 409, one persisted hold/owner |
| Concurrent identical owner/key | Eight requests: one 201, seven 200, one hold ID and one allocation |
| Atomic allocation | Conflicting/missing-seat requests leave no partial allocation or consumed key; overlapping requests produce one whole winner |
| Lifecycle and authorization | Owner-only GET/DELETE, ignored client userId, terminal replay, same key across owners, release/replacement safety |
| Expiry races | Ten expired-hold release versus replacement races preserve both replacement seat pointers |
| Lock behavior | pg_stat_activity confirms a blocked inventory-lock query; allocation createdAt is after the blocker releases |
| Lock timeout | A held PostgreSQL row lock returns 503/Retry-After after the 2-second lock bound; no key/allocation remains; same key succeeds afterward |
| Restart | Second application context restarted; a previously committed key replays the original hold |
| Database constraints | Composite FK rejects pointing a seat at a hold without matching seat membership |
| Fresh schema | Testcontainers database migrates through V4 |
| Existing database | Compose logs show public schema version 3 upgrading successfully to 4; existing volume retained |
| Compose | Config validation, image build and healthy app/PostgreSQL startup passed |
| Container runtime | Non-root UID 10001; persisted Flyway version 4 |
| Container HTTP smoke | Readiness/catalog/login, two-seat create, replay, cross-user 404, occupied-seat 409, invalid-CSRF 403, release, retry after release and logout passed |

The application instances in tests are separate Spring contexts, embedded HTTP
servers and Hikari pools (10 connections each) in one JVM, sharing one real
PostgreSQL container. They exercise independent application components and database
coordination, not separate hosts, network partitions or database failover.

An initial test caught PostgreSQL lock timeout SQLSTATE 55P03 surfacing as an
UncategorizedSQLException and HTTP 500. An explicit recognized-SQLSTATE fallback
now maps it to 503; the full final suite passed that regression. Other SQL errors
are not silently classified as expected contention.

## Early contention baseline

The opt-in ReservationIT.measureHotAndDistinctSeats harness sends one synchronized
burst of 24 HTTP requests through the two servers. Each request has a distinct
owner-scoped key. Hot requests compete for one seat; distinct requests each target
one of 24 seats. Inventory is preinitialized. Login/CSRF setup occurs before the
timed request. Latency includes HTTP, application work, pool queuing, database work
and lock waits. There is no injected failure, renewal, release or expiry during
the burst. Outcomes and final ownership counts are asserted after each workload.

Results from the full verification run completed at 17:53 Singapore time:

| Workload | Requests/concurrency | Success/conflict/error | Burst wall time | All-response p50/p95/p99 |
| --- | --- | --- | --- | --- |
| Hot seat | 24 / 24 | 1 / 23 / 0 | 312.17 ms | 226.57 / 296.63 / 300.86 ms |
| Distinct seats | 24 / 24 | 24 / 0 / 0 | 247.97 ms | 211.34 / 243.96 / 247.79 ms |

Hot-seat successful-request latency was 181.11 ms (one sample). Hot-seat conflict
p50/p95/p99 was 229.12/296.63/300.86 ms (23 samples). Distinct-seat successful-request
percentiles equal that workload's all-response values. Burst successful completion
rates were 3.20/s and 96.79/s respectively; these are finite-burst observations,
not sustained throughput or capacity estimates. With 24 samples p99 is the maximum.

There is no controlled warmup, repeated-trial confidence interval, saturation
sweep or concurrent resource sampling. A dedicated lock test observed an actual
wait through pg_stat_activity; the baseline does not report sampled lock-wait
duration. Do not infer scaling limits or justify a cache/alternate locking strategy
from this small baseline. It establishes a reproducible starting point and verifies
successful work under contention. Later checkout/performance increments repeat and
extend it with longer workloads and database/resource observations.

## Reproduce

With Docker running:

```powershell
.\mvnw.cmd verify
.\mvnw.cmd verify -Dreservation.benchmark=true
# Run only the baseline when investigating measurements:
.\mvnw.cmd verify '-Dit.test=ReservationIT#measureHotAndDistinctSeats' -Dreservation.benchmark=true
docker compose config --quiet
docker compose --profile app up --build --detach --wait
```

The normal suite deliberately skips only the opt-in measurement. The full run
recorded above enabled it and had no skipped tests. Testcontainers uses disposable
databases; it does not alter Compose data. The existing Windows Maven wrapper/cache
limitation described in authentication-verification.md remains: local verification
used cached Maven 3.10.0 directly with JAVA_HOME set to JDK 25 and
`-Dmaven.repo.local=.cache/repository`. The Windows sandbox could not read some
existing cached JARs, so verification ran outside it. No build/runtime dependency
or wrapper was changed for this feature.

Ignored .cache/reservations-verify.log and .cache/reservations-compose.log retain
raw local results; Maven XML reports are under target. The synthetic local smoke
script is .cache/reservations-smoke.ps1; the README contains the supported API
sequence. Its first attempt incorrectly assumed PowerShell had dropped a CSRF
header retained on its WebSession. The corrected check supplies an explicitly
invalid token; real Java HTTP tests independently check missing CSRF.

No CI run, commit, push, PR, process-kill experiment, cloud deployment or sustained
load test is claimed. Successful-key retention is currently unpruned. Payment and
expiry interaction remains outside this increment.
