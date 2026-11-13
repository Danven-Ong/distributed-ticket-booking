# Checkout and payment-service contract

## Ownership

Booking owns holds/inventory, checkout price snapshots and confirmation versus
compensation. Payment owns attempts, provider integration/reconciliation/refunds
and its database/migrations. Simulator owns the provider ledger. Production code
communicates only through HTTP; no foreign table access or shared domain classes.
See [ADR 0006](../architecture/decisions/0006-separate-payment-service.md).

## Customer API: booking

Existing session cookies are required; POST requires fresh CSRF. Ownership comes
from AuthenticatedAccount, never JSON. Responses use no-store. Missing/foreign
resources return 404, unauthenticated access 401, invalid CSRF 403, malformed input
or missing/invalid keys 400, business/key conflicts 409 and recognized transient
SQL failures 503 with Retry-After: 1.

| Request | Result |
| --- | --- |
| POST /api/v1/checkouts, {holdId}, Idempotency-Key | 201 new checkout and initial durable payment request; 200 existing key/hold |
| GET /api/v1/checkouts/{id} | Saved purchase terms, original deadline, booking reference and latest paymentRequest observation |
| POST /api/v1/checkouts/{id}/payment-attempts, {previousPaymentId}, Idempotency-Key | 202 new successor handoff; 200 original successor request |
| GET /api/v1/checkouts/{id}/payment-attempt-requests/{requestId} | Original request, its payment ID once known, phase and saved observation |

Checkout Location is its GET route. Retry Location is the stable payment-attempt-
request GET route. A booking request ID differs from the financial payment ID,
which payment assigns asynchronously. request.phase is HANDOFF, POLL, REFUND or
DONE. observed paymentStatus/version/observedAt identify the last received fact;
paymentId is null until the handoff response is resolved. DONE with no payment ID
means a definitive unaccepted deadline rejection; checkout reports EXPIRED.

Checkout status is PAYMENT_PENDING, DECLINED, EXPIRED, CONFIRMED, REFUND_PENDING,
REFUNDED or ACTION_REQUIRED. Unknown financial work remains pending after hold
expiry. A declined released hold also reports EXPIRED at checkout level; hold GET
distinguishes RELEASED. Current confirmation takes precedence over observations.

Keys are 1-128 ASCII letters/digits or . _ : -, account- and operation-scoped.
Checkout keys bind to hold; retry keys bind to checkout and previous payment ID.
Changed input returns 409. Different keys for the same hold/predecessor converge.
Old retry replay never advances another generation. Keys/history are unpruned.

Snapshot server-derived per-seat SGD prices and total once. Hold reserves seats,
not a price. No trusted client amount/owner. One checkout per hold; payment retry
requires its current irrevocably confirmed decline, active unreleased hold and
unchanged current seat ownership. A pending handoff blocks another request before
the financial ID is known. No operation extends expiry. New attempts get new
payment IDs; network retry preserves request/payment identities.

## Internal payment API

Bearer BOOKING_PAYMENT_TOKEN identifies the booking integration. Customer cookies
alone are rejected. Missing/invalid token returns 401; authenticated paths outside
/internal/v1 return 403. IDs/keys are integration-scoped. Separate PROVIDER_TOKEN
authenticates provider HTTP. No browser CSRF/session mechanism is used internally.

| Request | Contract |
| --- | --- |
| POST /internal/v1/checkouts/{id}/attempts | {amountMinor,currency,holdDeadline,previousPaymentId}; Idempotency-Key=booking request UUID; 201 new payment, 200 original/converged payment |
| GET /internal/v1/checkouts/{id} | Current payment and immutable purchase binding |
| GET /internal/v1/payments/{id} | Current/historical financial state |
| POST /internal/v1/payments/{id}/refunds | {checkoutId}; Idempotency-Key=durable booking refund command; 202 new full refund, 200 existing refund |
| GET /internal/v1/payments/{id}/refund | Full refund state; 404 if no refund record |

Financial responses contain checkoutId, paymentId, previousPaymentId, amountMinor,
currency, holdDeadline, status, version (per payment), actionRequired and refundId.
Status is PENDING, DECLINED, SUCCEEDED, REFUND_PENDING or REFUNDED. New work after
deadline returns 409 with code=DEADLINE_EXPIRED only if that command was not
accepted; known commands replay first. Other 409s never prove absence of an
earlier uncertain commit. Binding changes/unresolved predecessors return 409;
bad input 400; foreign/missing integration resources 404; transient SQL 503.

Unique predecessor/initial/unresolved constraints fence races. Only confirmed
decline may advance. A database trigger rejects changing decline into success.
Refunds are one full refund per payment, created only from booking instructions.
Payment never refunds solely because booking is unreachable.

## Provider and recovery

Payment alone calls the simulator's authenticated PUT/GET /payments/{paymentId}
and PUT /payments/{paymentId}/refund. Amount/currency/deadline bindings are durable;
repeated submission/refund does not repeat the intended effect. Simulator status
is PENDING/DECLINED/SUCCEEDED/REFUNDED. Decline is immutable. New provider submission
after deadline is declined; previously accepted delayed work may succeed late.
No real charges/cards. Its own V1 migration history stays unchanged.

Enable SIMULATOR_FAULTS_ENABLED only for local operator demonstrations. Authenticated
PUT /faults/next configures {outcome: SUCCESS|DECLINE, delayMillis: 0..300000,
loseResponse: boolean, loseRefundResponse: boolean}. Selection is ephemeral;
accepted ledger facts/delays and response suppression persist. GET still discovers
outcomes when submission/refund responses are suppressed.

Workers in booking/payment have durable five-second leases, two-second HTTP
timeouts, 1/2/4/8/10-second backoff and two-minute per-phase automatic budgets.
No HTTP occurs within inventory or financial mutation transactions. Financial
and coordination exhaustion remain durable/actionable, never assumed declined.
See the [recovery/cutover runbook](checkout-recovery.md) and
[verification report](payment-service-verification.md). Owner-only confirmed booking
details and cursor-paginated history are described in the [README](../../README.md#booking-details-and-history-api).
Kafka, callbacks, customer cancellation, availability/UI and cloud provisioning
remain excluded.
