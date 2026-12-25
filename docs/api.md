# API

Customer base: `http://localhost:8080/api/v1` (Nginx, in front of Booking). IDs are UUIDs, timestamps are UTC
and amounts are SGD cents. Lifecycle and recovery rules are in the
[system design](SYSTEM_DESIGN.md).

## Authentication

| Method and path | Result |
| --- | --- |
| GET `/auth/csrf` | `{headerName, token}`; may create an anonymous session |
| POST `/auth/login` | Form fields `username`, `password`; 200 `{id, username}`; [rate limited](#rate-limits) |
| GET `/auth/me` | `{id, username}` or 401 |
| POST `/auth/logout` | 204; invalidate current session and expire cookie |

Catalog and availability reads are public. Other routes need the `SESSION` cookie,
and POST/DELETE also need CSRF; fetch a fresh token after login or logout.

## Catalog and availability

| GET path | Result |
| --- | --- |
| `/events?limit=20&offset=0` | Array of `{id, title, venue, startsAt, currency}` |
| `/events/{id}` | One performance |
| `/events/{id}/seats` | Array of `{id, label, priceMinor}` (layout, not availability) |
| `/events/{id}/availability` | `{occurrenceId, startsAt, asOf, seats: [{id, status}]}` |

Limit 1–100 (default 20); offset 0–10000. Seat status is `AVAILABLE`, `HELD` or
`BOOKED`, as of the Inventory snapshot time `asOf`, up to a second earlier. Availability returns 404 for an
unpublished Catalog and 503 when Inventory is unavailable.

## Holds

| Method and path | Body and result |
| --- | --- |
| POST `/holds` | `{occurrenceId, seatIds}` plus `Idempotency-Key`; 202 while pending, 200 once completed; stable Location; [rate limited](#rate-limits) |
| GET `/holds/{id}` | Owner-only request and lifecycle state, including rejections |
| DELETE `/holds/{id}` | 202 release operation; Location is its status read |
| GET `/holds/{id}/release` | Durable release status and reason |

Request 1–6 distinct seats from one published performance. A pending request owns
no seats. `creationStatus` is PENDING, ACCEPTED, REJECTED or ACTION_REQUIRED, with a
stable `reason` code. After acceptance, `status` is ACTIVE, EXPIRED, RELEASED,
CONFIRMED or CANCELLED, and `expiresAt` is set once (at most five minutes). Live
lifecycle reads return 503 while Inventory is down; pending and rejected reads stay local.

## Checkouts

| Method and path | Body and result |
| --- | --- |
| POST `/checkouts` | `{holdId}` plus `Idempotency-Key`; 201 new, 200 existing; Location is checkout GET |
| GET `/checkouts/{id}` | Saved terms, deadline, booking ID and latest payment request |
| POST `/checkouts/{id}/payment-attempts` | `{previousPaymentId}` plus `Idempotency-Key`; 202 new attempt, 200 replay |
| GET `/checkouts/{id}/payment-attempt-requests/{requestId}` | Original request and its saved payment observation |

After payment succeeds, checkout reports `FINALIZATION_PENDING` until Inventory
accepts the allocation. `inventoryOperation` reports that coordination separately
from payment. An unknown outcome stays pending; only a definitive rejection triggers
a refund.

## Bookings and cancellation

| Method and path | Result |
| --- | --- |
| GET `/bookings/{id}` | Owner-only purchase, including cancelled bookings |
| GET `/bookings?limit=20&cursor=...` | `{items, nextCursor}`; pass `nextCursor` unchanged, null at the end |
| POST `/bookings/{id}/cancellation` | No body; `Idempotency-Key`; 202 new, 200 existing; Location is booking GET |

Status is `CONFIRMED`, `CANCELLING` or `CANCELLED`, with progress in `cancellation`.
Inventory checks ownership and the event-start cutoff. A rejection reports REJECTED
and keeps the booking confirmed; only accepted release completes cancellation and
starts a full refund (`NOT_REQUESTED`, then `PENDING` or `REFUNDED`).

## Keys and errors

`Idempotency-Key`: 1–128 ASCII letters, digits or `. _ : -`, scoped to the account
and bound to the request. Retry with the same key and body; a changed body returns 409.
Errors use Problem Details JSON.

| Status | Meaning |
| --- | --- |
| 400 | Malformed IDs/body/cursor/pagination, invalid seat list or missing/invalid key |
| 401 | Missing session or invalid login/service credential |
| 403 | Missing/invalid CSRF, or forbidden authenticated service path |
| 404 | Missing/foreign-owned resource or occurrence; for Reporting, not yet projected |
| 409 | Readiness absent, pending hold, changed key binding or ineligible transition |
| 429 | Too many holds or logins; `Retry-After` says how many seconds to wait |
| 503 | Live Inventory read unavailable or transient database contention |

### Rate limits

| Request | Limit |
| --- | --- |
| POST `/holds`, per account | 10 at once, then one every 6 s |
| POST `/holds`, all accounts together | 10 per second |
| POST `/auth/login`, per username and address | 10 at once, then one every 6 s |

A 429 means nothing was saved, so retry with the same `Idempotency-Key`. Repeats of a request count
too. No other route is limited. Compose turns the limits on; `RATE_LIMIT_ENABLED`,
`RATE_LIMIT_HOLDS_PER_CUSTOMER`, `RATE_LIMIT_HOLDS_OVERALL` and `RATE_LIMIT_LOGINS` change them.

## Internal APIs

Bearer tokens, not customer sessions, authenticate these endpoints.

| Service, token | Method and path | Contract |
| --- | --- | --- |
| Booking :8080, `CATALOG_OPERATOR_TOKEN` | POST `/internal/v1/catalog/publications/{id}` | 202 saved publication or replay, stable status Location |
| Booking :8080, `CATALOG_OPERATOR_TOKEN` | GET `/internal/v1/catalog/publications/{id}` | Version/hash, `PUBLISHING`/`INVENTORY_READY`/`REJECTED` and reason |
| Inventory :8083, `INVENTORY_READ_TOKEN` | GET `/internal/v1/catalog/{id}` | Installed version/hash and time; 404 if absent |
| Inventory :8083, `INVENTORY_READ_TOKEN` | GET `/internal/v1/holds/{id}?owner={accountId}` | Current hold, frozen prices and `asOf` |
| Inventory :8083, `INVENTORY_READ_TOKEN` | GET `/internal/v1/events/{id}/availability` | Occupancy without customer identities |
| Inventory :8083, `INVENTORY_READ_TOKEN` | GET `/internal/v1/operations/{id}?owner={accountId}` | Durable decision; 404 means unknown, not rejected |
| Payment :8082, `BOOKING_PAYMENT_TOKEN` | GET `/internal/v1/checkouts/{id}` | Read-only: current payment and saved purchase binding |
| Payment :8082, `BOOKING_PAYMENT_TOKEN` | GET `/internal/v1/payments/{id}` | Current or historical financial state |
| Payment :8082, `BOOKING_PAYMENT_TOKEN` | GET `/internal/v1/payments/{id}/refund` | Refund state; 404 without refund |

Inventory mutations use [versioned Kafka contracts](../contracts/v1/allocation-message.schema.json).
Booking drives Payment only through [Kafka financial contracts](../contracts/v1/payment-message.schema.json).
Payment's HTTP routes are read-only diagnostics.

## Reporting

Base: `http://localhost:8084/api/v1/reports`. Bearer `REPORTING_READ_TOKEN`; responses
are `no-store`. Reporting reads only its own projections and never authorizes work.

| GET path | Result |
| --- | --- |
| `/occurrences` | `{generatedAt, freshness, diagnostics, occurrences, unattributed}` |
| `/occurrences/{id}` | `{generatedAt, freshness, diagnostics, occurrence}`; 404 problem with `freshness` and `diagnostics` when no projected checkout names it |

Each occurrence has `confirmedBookings`, `confirmedSeats`, `cancelledBookings`,
`refundRequiredCheckouts`, `openCheckouts`, `expiredCheckouts`, `capturedMinor`,
`refundedMinor` and `netCashFlowMinor` (captured minus refunded: cash flow, not
revenue). Booking counts come only from checkout facts; cash sums every payment
attempt. `unattributed` holds payments whose checkout fact has not arrived yet.

`freshness.status` is the worst of the `booking` and `payment` sources: `REBUILDING`
(fresh database or rebuild until both catch up), `STALE` (no recent lag sample, or behind
for over 30 s) or `FRESH`. Each source reports `lastAppliedAt`, `lastProcessedAt`,
`lagRecords`, `lagSampledAt`, `caughtUpAt` and `lagSeconds`. FRESH means everything
published to Kafka has been consumed; it does not see facts still in a producer's outbox,
and `diagnostics.unresolvedQuarantinedCount` counts facts left out that no operator has
resolved (`quarantinedCount` also includes resolved ones). FRESH describes the data, not
the projector: a stopped listener on a quiet system stays FRESH until the next fact
arrives, then turns STALE.

## Provider simulator

Base: `http://localhost:8081`. Requires bearer `PROVIDER_TOKEN` (Compose:
`SIMULATOR_TOKEN`), except for health. `SIMULATOR_RESPONSE_DELAY_MS` (default 0) delays every
payment reply, to imitate a real provider under load.

| Method and path | Contract |
| --- | --- |
| PUT `/payments/{paymentId}` | Submit `{amountMinor,currency,deadline}`; repeats preserve the payment |
| GET `/payments/{paymentId}` | Read payment status |
| PUT `/payments/{paymentId}/refund` | Request an idempotent full refund |
| GET `/health` | Public health probe |
| PUT `/faults/next` | `{outcome: SUCCESS\|DECLINE, delayMillis: 0..300000, loseResponse, loseRefundResponse}`; needs `SIMULATOR_FAULTS_ENABLED=true` |
