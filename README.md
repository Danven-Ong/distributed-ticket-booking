# Distributed Ticket Booking System

[![CI](https://github.com/Danven-Ong/distributed-ticket-booking/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Danven-Ong/distributed-ticket-booking/actions/workflows/ci.yml)

A backend for booking assigned seats at events, built as Java microservices. It never sells the
same seat twice, even when a service crashes mid-purchase.

**Stack:** Java 25, Spring Boot, PostgreSQL, Flyway, Kafka, Redis, Nginx, Docker Compose, OpenTelemetry,
Grafana, Tempo, Loki, Prometheus, JUnit, Testcontainers, GitHub Actions, Terraform, Azure.

## Highlights

- **Event-driven microservices:** four Spring Boot services, each with its own PostgreSQL
  database, coordinated over Kafka by a saga with a transactional outbox.
- **Correct under failure:** exactly-once effects, idempotent APIs, and timed drills for
  crashes, outages and lost messages.
- **Load balanced:** Nginx shares requests between two copies of Booking; killing one mid-sale
  loses no purchase.
- **Cached reads:** Redis holds seat availability for a second, cutting the load on Inventory's
  database twelvefold at 400 visits per second.
- **Rate limited:** both copies of Booking share one count in Redis. With 30 buyers arriving per
  second, 10 are served in the usual 1.6 s and the rest get a quick 429.
- **Distributed tracing:** OpenTelemetry traces across HTTP and Kafka, with logs and metrics,
  in Grafana.
- **Infrastructure as Code:** Terraform deploys the stack to Azure with only SSH exposed.
- **CI pipeline:** GitHub Actions runs 400+ tests against real PostgreSQL and Kafka
  (Testcontainers), black-box system tests, container smokes and image scans in parallel, then
  publishes the scanned images to GitHub Container Registry.

## Architecture

Each service owns its database. Nothing depends on Reporting.

![Architecture: services coordinate through Kafka, each with its own database; traces, logs and metrics flow to Grafana](docs/architecture.svg)

Details: [system design](docs/SYSTEM_DESIGN.md).

## What it does

- **Holds:** 1–6 seats held atomically; Inventory is the only allocator.
- **Checkout:** saved prices, idempotent retries and lost-response recovery. Payment
  reconciles uncertain provider outcomes and refunds money captured after a hold expired.
- **Cancellation:** Inventory-confirmed release with a full refund.
- **Reporting:** its own projections built from Kafka, rebuildable offline; checkout never
  depends on it.
- **Security:** session auth with CSRF, owner-only history, scoped service tokens, and a
  Kafka identity with topic ACLs per service.

## How it stays correct

- **Exactly-once effects:** a transactional outbox and per-message receipts make each
  message take effect once, even when Kafka delivers it twice.
- **No head-of-line blocking:** a message that arrives out of order waits aside, and the rest
  of its partition keeps flowing.
- **Visible failures:** bad messages are quarantined and can be replayed. A consumer that
  lost its place in Kafka stops and reports it instead of silently skipping messages.
- **Repair tools:** a message Kafka lost is resent from the sender's outbox or, if it is gone
  everywhere, marked lost by an operator under strict checks.
- **Saga recovery:** retries keep their original IDs, and silence never triggers a refund.

## Tested by breaking it

| What was broken | What happened |
| --- | --- |
| A service crashed partway through a message, 8 cases | All recovered within 2.6 s of restart |
| Kafka paused for 60 s during purchases | Caught up in 25.1 s; every accepted checkout was confirmed |
| Payment, Inventory or Reporting stopped | Recovered 6.6 s, 3.0 s and 1.2 s after restart |
| One of two copies of Booking killed for 60 s (one run) | All 901 purchases confirmed; some waited up to 57 s |

No run found a duplicate seat, charge or refund. Run on a 16 GB laptop; times are the slowest of
three runs unless noted.

**Limits:** everything runs on one machine with a single Kafka broker, not on Kubernetes. Payments
are simulated.

Details: [failure tests](docs/SYSTEM_DESIGN.md#testing).

## Load tested

Load tests on one laptop found each bottleneck, and the fixes raised the limits:

- **Purchases:** from under 2 per second to 8, confirmed by repeated runs; up to 20 in a single run.
- **Browsing:** from about 100 visits per second to 400, with a better query and a Redis cache.
- **Rush of 30 buyers per second:** with rate limits, 10 purchases per second go through. Without them,
  it collapsed to about 3, in runs that also ran out of memory.

Details: [performance](docs/PERFORMANCE.md).

## Observability

One checkout can be followed across every service in Grafana: its HTTP request, each
Kafka hop, the provider call and the Reporting projection, with the log lines of each step.

- **Traces across Kafka:** each outbox row stores its trace context and the relay sends it
  as a Kafka header, so every hop links to the step that caused it, with queue time recorded.
- **Searchable by business ID:** spans carry checkout, hold and correlation IDs.
- **Logs tied to traces:** JSON logs with trace IDs; open a trace's logs in one click.
- **Metrics:** request rates, errors, p95 latency and connection pools per service.
- **Private by default:** error messages, raw URLs and SQL values never leave a service,
  and metrics are served on a port Compose never publishes.

Part of one checkout trace: Booking calls Inventory to check the hold.

![Grafana trace: Inventory's work nested under Booking's HTTP call](docs/images/azure/03c-booking-calls-inventory.png)

Details: [observability](docs/SYSTEM_DESIGN.md#observability).

## Deployed on Azure

Terraform provisions one Ubuntu VM in Azure (virtual network, firewall, public IP) and
cloud-init installs Docker; the whole stack then runs there under Compose. Only SSH is open,
and only from one IP: the app and Grafana are reached through an SSH tunnel. Deployed,
smoke-tested end to end, traced in Grafana, then destroyed with `terraform destroy`.

![Azure portal: the resources Terraform created](docs/images/azure/01-portal-resource-group.png)

Details: [Azure deployment](infra/azure/README.md).

## Quick start

Needs Docker Desktop and PowerShell 7.

```powershell
if (-not (Test-Path .env)) { cp .env.example .env }
docker compose --profile app up --build --detach --wait
./scripts/demo.ps1   # publishes a concert, then buys and cancels a ticket
```

To call the [API](docs/api.md) yourself, use the demo account `alice` or `bob`, password `demo-password`.

To stop, run `docker compose --profile app down`. Bookings are kept for next time.

**Without building:** use the images CI published from `main`.

```powershell
docker compose -f compose.yml -f compose.ghcr.yml --profile app up --detach --wait
```

**With traces, logs and metrics:** open Grafana at <http://localhost:3000> as `admin`, with
`GRAFANA_ADMIN_PASSWORD` from `.env`.

```powershell
$env:OTEL_EXPORT_ENABLED = 'true'
docker compose --profile app --profile observability up --build --detach --wait
```

## Tests

With JDK 25, Node.js 24 and Docker running:

```powershell
.\mvnw.cmd clean verify                          # unit and integration tests
.\mvnw.cmd -Psystem-tests -pl system-tests verify # black-box system tests, ~5 min
.\mvnw.cmd -Pacceptance -pl system-tests verify   # timed failure drills, ~16 min
```

[CI](.github/workflows/ci.yml) also runs the container smokes, Kafka ACL checks and
image scans.

## Documentation

- [System design](docs/SYSTEM_DESIGN.md): ownership, workflows, messaging and recovery.
- [Performance](docs/PERFORMANCE.md): load tests that found a bottleneck, before and after the fix.
- [API reference](docs/api.md): endpoints, authentication and errors.
- [Operations](scripts/README.md): message repair, offsets, rebuilds and upgrades.
- [Infrastructure](infra/azure/README.md): Terraform for an Azure VM, deploy, tunnel and
  teardown, with screenshots of a verified run.
