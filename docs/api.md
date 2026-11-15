# API

Customer base: `http://localhost:8080/api/v1`. IDs are UUIDs; timestamps are UTC;
amounts are SGD cents. See [workflow](workflow.md) for lifecycle and recovery rules.

## Authentication

| Method and path | Result |
| --- | --- |
| GET `/auth/csrf` | `{headerName, token}`; may create an anonymous session |
| POST `/auth/login` | Form fields `username`, `password`; 200 `{id, username}` |
| GET `/auth/me` | `{id, username}` or 401 |
| POST `/auth/logout` | 204; invalidate current session and expire cookie |

Catalog and seat-availability reads are public. Other customer routes need the `SESSION` cookie.
POST/DELETE requests also need CSRF; fetch a fresh token after login/logout.

## Catalog

| GET path | Result |
| --- | --- |
| `/events?limit=20&offset=0` | Array of `{id, title, venue, startsAt, currency}` |
| `/events/{id}` | One performance |
| `/events/{id}/seats` | Array of `{id, label, priceMinor}` |

Limit: 1–100 (default 20). Offset: 0–10000 (default 0). Seats show layout, not availability.

## Seat availability

| GET path | Result |
| --- | --- |
| `/events/{id}/availability` | `{occurrenceId, startsAt, asOf, seats: [{id, status}]}` |

Status is `AVAILABLE`, `HELD` or `BOOKED`, ordered by seat label then ID as in the
layout endpoint. `asOf` is the database statement time used for every hold-expiry
comparison. Released holds and holds expiring at or before `asOf` are available;
uncancelled bookings remain booked. Cancelled seats are available unless allocated again. Includes seats without inventory rows.

Returns 200 with empty `seats` for an empty layout, 404 for a missing performance
and 400 for a malformed UUID. Responses use `Cache-Control: no-store`; no owner,
hold or booking identities are exposed. Availability is advisory: a later hold
can return 409 after another customer claims a seat. Started performances remain
readable; `AVAILABLE` describes occupancy, while hold creation rejects started events.

## Holds

| Method and path | Body and result |
| --- | --- |
| POST `/holds` | `{occurrenceId, seatIds}` plus `Idempotency-Key`; 201 new, 200 replay, with Location |
| GET `/holds/{id}` | Owned hold, including terminal holds |
| DELETE `/holds/{id}` | 204; repeat/expired release is harmless; confirmed/cancelled purchase hold returns 409 |

Supply 1–6 distinct seats from one performance.

## Checkouts

| Method and path | Body and result |
| --- | --- |
| POST `/checkouts` | `{holdId}` plus `Idempotency-Key`; 201 new, 200 existing key/hold; Location is checkout GET |
| GET `/checkouts/{id}` | Saved terms, original deadline, booking ID and latest observed payment request |
| POST `/checkouts/{id}/payment-attempts` | `{previousPaymentId}` plus `Idempotency-Key`; 202 new successor request, 200 replay/convergence |
| GET `/checkouts/{id}/payment-attempt-requests/{requestId}` | Original durable request and its saved payment observation |

## Booking details and history

| GET path | Result |
| --- | --- |
| `/bookings/{id}` | Owner-only purchase, including cancelled bookings |
| `/bookings?limit=20&cursor=...` | `{items, nextCursor}`; confirmed and cancelled purchases |

Limit: 1–100 (default 20). Pass `nextCursor` unchanged; null means the end.

Booking status is `CONFIRMED` or `CANCELLED`. Detail and each history item include
`cancellation` (null before cancellation), while retaining original prices and seats.
Checkout GET reports `CANCELLED` after cancellation; the original hold also reports
`CANCELLED` and remains consumed.

## Customer cancellation

| Method and path | Body and result |
| --- | --- |
| POST `/bookings/{id}/cancellation` | No body; requires session, CSRF and `Idempotency-Key`; 202 accepted, 200 existing cancellation; Location is booking GET |

Returns `{id, bookingId, cancelledAt, status: CANCELLED, refund: {status, amountMinor,
currency, observedAt, actionRequired}}`. Booking detail/history expose the same object.
Refund status is `PENDING` or `REFUNDED`; `observedAt` timestamps the latest saved
payment observation, which may predate cancellation. Pending includes unknown or
unavailable outcomes; `actionRequired` signals exhausted recovery or an inconsistent
response. A 202 confirms cancellation and durable refund work, not refund completion.

Only an owned confirmed booking is eligible, strictly before performance start by
fresh database time after lock waits. The whole saved checkout amount is refunded;
all seats are released together at cancellation commit. Cancellation is final even
while the refund is pending. Missing and foreign bookings both return 404; cutoff
returns 409. Responses use `Cache-Control: no-store`.

Keys are customer-scoped and bound to a booking. Same/different-key repeats converge
on one cancellation and return current refund progress, including after cutoff;
reusing a successful key for another booking returns 409. Rolled-back requests
consume no key. Repeating a cancellation does not reset a recovery budget.

## Keys and errors

`Idempotency-Key`: 1–128 ASCII letters, digits or `. _ : -`.
Reuse the same key and body when retrying a request.

Customer API errors use Problem Details JSON.

| Status | Meaning |
| --- | --- |
| 400 | Malformed IDs/body/cursor/pagination, invalid seat list or missing/invalid key |
| 401 | Missing session or invalid login/service credential |
| 403 | Missing/invalid CSRF, or forbidden authenticated service path |
| 404 | Missing/foreign-owned resource, occurrence or requested seat |
| 409 | Occupied seats, started event, changed key binding or ineligible transition |
| 503 | Recognized transient database contention; `Retry-After: 1` |

## Internal payment API

Base: `http://localhost:8082/internal/v1`. Requires bearer `BOOKING_PAYMENT_TOKEN`.

| Method and path | Contract |
| --- | --- |
| POST `/checkouts/{id}/attempts` | `{amountMinor,currency,holdDeadline,previousPaymentId}`; key = booking request UUID; 201 new payment, 200 replay/convergence |
| GET `/checkouts/{id}` | Current payment and saved purchase binding |
| GET `/payments/{id}` | Current or historical financial state |
| POST `/payments/{id}/refunds` | `{checkoutId}`; key = durable booking refund command; 202 new full refund, 200 existing |
| GET `/payments/{id}/refund` | Full-refund state; 404 without refund record |

## Provider simulator

Base: `http://localhost:8081`. Requires bearer `PROVIDER_TOKEN`
(Compose: `SIMULATOR_TOKEN`), except for health.

| Method and path | Contract |
| --- | --- |
| PUT `/payments/{paymentId}` | Submit `{amountMinor,currency,deadline}`; repeated calls preserve the same payment |
| GET `/payments/{paymentId}` | Read payment status |
| PUT `/payments/{paymentId}/refund` | Request an idempotent full refund |
| GET `/health` | Public health probe |
| PUT `/faults/next` | Local faults: `{outcome: SUCCESS\|DECLINE, delayMillis: 0..300000, loseResponse, loseRefundResponse}` |

Fault controls require `SIMULATOR_FAULTS_ENABLED=true`.
