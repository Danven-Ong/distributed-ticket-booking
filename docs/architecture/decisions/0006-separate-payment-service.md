# 0006: Payment owns financial state behind an HTTP contract

Status: accepted for the local checkout revision. Supersedes ADR 0005's financial
placement; its sequential-attempt and strict-expiry policies remain.

## Ownership and deployment

Booking keeps catalog/authentication, holds/inventory, saved checkout terms,
permanent booking allocation and the irreversible compensation decision. Payment
owns attempts, command idempotency, provider HTTP, financial reconciliation and
refunds. A third application simulates the external provider. Each has an
independently built executable/image and private database/migration history.
No service reads another service's tables or imports its domain classes.

All three builds live under services/booking, services/payment and
services/payment-simulator; the root POM aggregates builds only. See the
[structure guide](../service-structure.md) for local dependency direction and
the approved layout cleanup. Shared source repository does
not imply a shared runtime, database or release artifact. Local Compose uses six
containers: three JVMs and three independently credentialed PostgreSQL stores.
The provider and payment can be unavailable without blocking booking startup or
catalog/authentication/reservation operations.

## HTTP and durable coordination

Customer session/CSRF stays in booking. A separate bearer credential identifies
the booking integration at payment; a different credential authenticates payment
to provider. Scope command keys and payment groups to that authenticated client.
Never forward customer cookies as machine authentication. Protect traffic with
TLS outside local Compose. Credentials and response bodies are excluded from logs.

Booking saves a payment request in the same transaction as checkout. Its UUID is
the internal HTTP idempotency key. Payment atomically stores that key, immutable
amount/currency/deadline and a new financial payment ID before provider submission.
Payment's worker queries/submits the provider using that same payment ID. Booking
polls payment and stores time-stamped, versioned observations, not financial
authority. Versions are monotonic per payment; compare payment identity before
version. An old request/result cannot advance or overwrite a newer generation.

Confirmed decline is immutable. While the original hold remains active, booking
may save one successor request; payment creates one successor attempt. Concurrent
different keys converge at both boundaries. Unknown handoffs and unresolved
provider outcomes block a new attempt. Replay of a known predecessor returns its
original successor, even after expiry. All attempts reuse the saved purchase
terms and original deadline.

Payment serializes command keys first, then its checkout row; unique predecessor,
initial-attempt and unresolved-attempt indexes provide independent constraints.
Booking serializes customer keys with its account row, then checkout/hold/sorted
inventory as applicable. Every HTTP call occurs outside these transactions.
No distributed transaction, shared lock service or generic workflow engine.

## Confirmation and compensation

On SUCCEEDED, booking locks inventory and checks fresh database wall-clock time,
hold release and all current seat pointers. In one transaction it either creates
one permanent booking or records REFUND_REQUIRED with a durable refund command.
That decision is irreversible in the application flow. Old work cannot acquire
replacement inventory or turn compensation into a booking.

Payment accepts an authenticated, idempotent full-refund instruction, persists
refund work and reconciles the provider. It does not autonomously refund success
because booking is unreachable: booking might already have committed confirmation.
Both the original operation and compensation have independent durable recovery.
The provider's deadline check is an additional guard; booking's inventory safety
uses booking database time and does not assume synchronized clocks.

## Recovery and migration

Each worker claims one due item with SKIP LOCKED and a five-second durable lease.
Lease commit releases the row lock before HTTP; duplicate execution remains safe
after crashes/lease expiry. Per-request timeouts are two seconds; failed/pending
work backs off 1/2/4/8/10 seconds with a two-minute per-phase automatic budget.
Exhaustion retains the unresolved guard with ACTION_REQUIRED and operator resume
using the same identities. These are development targets, not capacity/SLO claims.

Keep applied V1-V5 unchanged. Export terminal legacy financial facts while the old
worker is stopped, verify them against the provider, import under payment ownership
and record booking-owned verification markers. Booking V6 refuses to drop legacy
financial tables without those markers or with unresolved legacy work. It retains
only request/observation data and preserves accounts, sessions, prices, inventory,
booking and payment identities. Fresh databases migrate V1-V6 normally.

## Evidence and revision triggers

See [service verification](../../development/payment-service-verification.md).
Tests launch independently packaged JVMs, use API-only communication and exercise
both lost-response boundaries, concurrency, restarts, compensation and existing-V5
cutover. Revisit capacity/leases with measured backlog, retention with operational
requirements and authentication with deployment requirements. Kafka remains for
the later confirmation workflow; gateways, meshes and additional services are
outside this increment.
