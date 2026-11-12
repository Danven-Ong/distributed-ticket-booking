# 0005: Durable checkout and sequential payment attempts

Status: selected for the checkout increment; verification is recorded separately.

Revision note, 12 November: sequential attempts and fixed expiry remain selected.
The financial ownership/topology in this ADR describes the earlier local code;
the user subsequently selected a separate payment microservice now. See the
[revised proposal](../../development/payment-service-proposal.md). That boundary
is implemented locally and superseded by [ADR 0006](0006-separate-payment-service.md).
Earlier verification remains dated evidence for the previous topology.

## Context

Inventory transactions cannot atomically commit with an external HTTP service.
Payment timeout means uncertainty. Holds have a fixed database-time deadline,
and a confirmed decline should allow another attempt without reacquiring a hold.

## Decision

Keep one checkout per hold, snapshot SGD seat prices at checkout creation, and
create the first durable payment attempt in the same transaction. A hold reserves
seats, not a price. Checkout and attempt-request keys have separate account-scoped
namespaces and persist without automatic pruning.

Each attempt ID is its simulator payment ID. A confirmed decline is immutable
and cannot later charge. Only a current, confirmed-declined attempt with an active,
unreleased, fully owned hold may create a successor. A unique predecessor and a
partial unique unresolved-attempt index fence concurrent requests. Multiple retry
keys targeting one predecessor map to the same successor. Replay never advances
another generation, even after that successor declines.

Mutations lock account (request-key claims only), checkout, hold, then inventory
in sorted seat order as applicable. Account-row serialization is deliberately
limited to short customer request transactions. Worker result application does
not acquire account locks. Allocation never locks a previous hold/checkout.
Fresh ownership/time checks occur after inventory waits. No HTTP occurs inside
these transactions.

A due-work SQL claim leases one payment for five seconds using SKIP LOCKED.
Each HTTP call has a two-second timeout. The worker first looks up status, then
idempotently submits a missing payment or refunds a known successful payment.
Duplicate workers and lease expiry remain safe because the simulator owns
durable submission/refund idempotency and local result application rechecks the
current attempt and allowed state. The lease is a coordination aid, not an
exactly-once external-effect claim.

Keep the original hold deadline. Success confirms all seats only while they
remain owned and unexpired at the post-lock database-time check. Confirmation
records booking membership and changes every current inventory pointer in one
transaction. Booked seats remain occupied after the hold deadline. Hold release
after confirmation is a conflict; customer booking cancellation is separate.
Release or expiry winning first requires refund. Success accepted before expiry
but discovered after expiry is refunded too. Stale work cannot steal replacement
inventory or overwrite a successor's outcome.

Unresolved work remains PENDING or REFUND_PENDING, including after hold expiry.
Failure backoff is 1, 2, 4, 8, then 10 seconds. Each phase has a two-minute recovery
budget; exhaustion retains the unresolved state with action_required=true,
owner-visible ACTION_REQUIRED, an error log and a runbook. Operator resumption
reuses the same payment identity. Callback infrastructure is unnecessary for this
pull-based increment.

The simulator runs as a separate HTTP process from the same image, selected by
--simulator, with its own PostgreSQL database and migration history. Its tables
are never queried by the booking application. Authenticated fault controls are
disabled by default and exist only for synthetic demonstrations/tests.

## Alternatives and consequences

A bounded checkout extension could reduce compensation near expiry, but changes
inventory claim semantics. Retaining the original deadline is easier to explain
and explicitly accepts more late refunds. Multiple simultaneous attempts would
require preventing concurrent charges; sequential attempts avoid that problem.
One attempt per hold would prevent useful retry after an authoritative decline.

The single recovery loop handles at most one work item per 500 ms tick per app
instance, plus HTTP duration. Its two-minute budget is a development target,
not a throughput or recovery SLA under arbitrary backlog. Production admission,
retention, capacity and external provider semantics require their own evidence.

## Verification and revision triggers

See CheckoutIT, ReservationIT and the checkout verification report. Revisit
expiry policy with product evidence, worker capacity with measured backlog, and
account-key serialization with measured per-account contention. Keep alternative
locking implementations and callbacks conditional on an actual need.
