# API

Customer base: `http://localhost:8080/api/v1`. IDs are UUIDs; timestamps are UTC;
amounts are SGD cents. See [system design](SYSTEM_DESIGN.md) for lifecycle and recovery rules.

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

Status: `AVAILABLE`, `HELD` or `BOOKED`, ordered by label/ID; `asOf` is the
snapshot time. Returns empty `seats` for an empty layout. `Cache-Control: no-store`.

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

Status: `CONFIRMED` or `CANCELLED`; `cancellation` is null until cancelled.
Hold and checkout GET also report `CANCELLED` after cancellation.

## Customer cancellation

| Method and path | Body and result |
| --- | --- |
| POST `/bookings/{id}/cancellation` | No body; `Idempotency-Key` required; 202 new, 200 existing; Location is booking GET |

Owned confirmed bookings before event start; cutoff returns 409, successful repeats
remain valid. Refund: `PENDING` or `REFUNDED`; 202 means accepted, not refunded.

## Keys and errors

`Idempotency-Key`: 1–128 ASCII letters, digits or `. _ : -`.
Keys are account-scoped and bound to the request; changed binding returns 409.
Reuse the same key and body when retrying.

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

## Internal Catalog APIs

These endpoints use bearer credentials rather than customer sessions.

| Service and credential | Method and path | Contract |
| --- | --- | --- |
| Booking, `CATALOG_OPERATOR_TOKEN` | POST `/internal/v1/catalog/publications/{id}` | 202 saved publication or replay, with a stable status Location |
| Booking, `CATALOG_OPERATOR_TOKEN` | GET `/internal/v1/catalog/publications/{id}` | Version/hash, `PUBLISHING`/`INVENTORY_READY`/`REJECTED`, optional reason and readiness observation time |
| Inventory, `INVENTORY_READ_TOKEN` | GET `/internal/v1/catalog/{id}` | Installed version/hash and installation timestamp; 404 if absent |

Publication freezes the current Catalog definitions. Inventory readiness acknowledges
installation; enforcing readiness on live allocation remains outside this stage.
See [system design](SYSTEM_DESIGN.md#transactional-outbox-and-consumer-idempotency) for delivery and repair behavior.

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
