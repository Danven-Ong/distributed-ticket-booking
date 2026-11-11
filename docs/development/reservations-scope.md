# Reservation contract

## Scope

Authenticated assigned-seat holds, retrieval, explicit release, database-time expiry,
atomic multi-seat allocation and durable successful-request idempotency. No checkout,
payment, confirmed booking, renewal, cancellation policy, availability endpoint,
Kafka, Redis, administrative writes or new CLI application is included.

## HTTP contract

All routes require the existing session cookie. POST and DELETE require a fresh
post-login CSRF token. Ownership is taken from AuthenticatedAccount.id(), never
from request JSON. Responses contain no account details and use no-store caching.

| Request | Result |
| --- | --- |
| POST /api/v1/holds with Idempotency-Key and `{occurrenceId, seatIds}` | 201 and Location for a new hold; 200 and the same Location for replay |
| GET /api/v1/holds/{id} | 200 with owned hold, including expired/released holds |
| DELETE /api/v1/holds/{id} | 204 after release; repeats and expired holds are harmless |

Responses contain `{id, occurrenceId, seatIds, status, createdAt, expiresAt}`.
Seat IDs are returned in PostgreSQL UUID order. A request contains 1–6 distinct,
non-null UUIDs belonging to one occurrence. Input order has no business meaning.
Every requested seat is allocated together, or the whole transaction rolls back.

Keys contain 1–128 ASCII letters, digits or `. _ : -`. Missing/invalid keys,
malformed UUIDs, invalid list sizes, duplicates and null inputs return 400.
Missing occurrence/seat returns 404. Started events, occupied seats and changed
input for an existing owner/key return 409. A different owner's hold returns the
same 404 as a missing hold for both GET and DELETE. Security retains 401 for an
unauthenticated request and 403 for missing/invalid CSRF; security filters run
before controller validation.

## Time and lifecycle

The allocation instant comes from PostgreSQL clock_timestamp() after acquiring
inventory locks. Expiry is the earlier of five minutes after allocation or event
start. An event already started at that instant cannot be reserved. The catalog
is read-only; rescheduling an event with active holds is not supported.

Status is derived from persisted facts: RELEASED if released_at is set, otherwise
EXPIRED if database time is at or beyond expires_at, otherwise ACTIVE. Only
ACTIVE can transition to RELEASED or EXPIRED. GET never renews a hold. A release
that acquires inventory locks after expiry leaves the status EXPIRED. Terminal
membership remains readable. No scheduler is needed to make a deadline effective.

An expired inventory pointer can be overwritten under the same seat lock. Release
clears pointers only WHERE hold_id equals the released hold ID. Thus stale release
work cannot erase a replacement hold. Expired pointers can remain in the database
until reclamation or release; a non-null pointer alone does not mean availability
is blocked. Catalog responses still describe definitions, not availability.

## Retry contract

A successful hold row also stores its owner's idempotency key and canonical seat
binding. Its unique (owner_id, idempotency_key) constraint coordinates duplicates
across processes. Different owners may use the same key. Different occurrences or
seat sets cannot reuse a successful owner's key; reordered seats can.

The key claim, hold membership and inventory pointers commit together. Failed
validation, missing seats, occupied-seat conflicts and aborted database transactions
consume no key. Retrying a failed business conflict can therefore succeed after
the seats become available. Successful keys remain bound to their original hold,
including after release/expiry. Replay reports its current state and never creates
a replacement. Keep the key when the HTTP response or commit outcome is uncertain.

This increment retains keys for the lifetime of hold records, with no automatic
pruning or claimed 24-hour window. Storage grows with successful holds. Retention,
archival and request admission controls require explicit operational policies before
production scale; there is no unlimited-load claim.

Transactions use READ COMMITTED, a 2-second per-lock wait limit, a 5-second statement
limit and a 10-second Spring transaction deadline. These conservative development
guardrails bound waiting; they are not measured SLOs or an end-to-end deadline.
Connection-pool acquisition has the existing 5-second bound. Recognized lock,
deadlock, serialization and statement timeouts return 503 with Retry-After: 1.
There is no automatic allocation retry in the server. Clients retry transient or
uncertain outcomes with the same key, with bounded backoff; a 409 occupied-seat
response is a business outcome, not a server failure.

## Files and completion checks

V4 creates booking.hold, hold_seat and seat_inventory with database foreign keys.
It initializes existing catalog seats; allocation initializes newly added/demo
seats in sorted order. HoldRepository owns bound SQL, HoldService transaction
orchestration, HoldController HTTP mapping, and HoldErrors transient failures.
AuthenticatedAccount exposes only trusted identity across the auth boundary.

ReservationIT uses real PostgreSQL, HTTP, authenticated sessions and two independent
application contexts/pools. It checks successful contention, atomic rollback,
concurrent duplicate keys, reordered input, principal-scoped keys, cross-user
denial, expiry/replacement races, stale release, lock timeout/retry, database time
after a lock wait, event-start bounds, pointer foreign keys and app restart.
An opt-in baseline measures hot-seat and distinct-seat cohorts using the same
HTTP path. See reservations-verification.md for actual results and limitations.

Payment remains a separate contract: later checkout must resolve payment/expiry
races and uncertain payment outcomes before consuming holds. This increment does
not add speculative payment states, deadline extensions or external calls.
