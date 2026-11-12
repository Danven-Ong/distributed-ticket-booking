# Separate payment microservice proposal

Status: implemented locally, 12 November 2026; uncommitted. The body preserves the reviewed preimplementation
design. Current behavior is specified in [the contract](checkout-scope.md) and
[ADR 0006](../architecture/decisions/0006-separate-payment-service.md); executed
evidence is in [service verification](payment-service-verification.md).
The later approved structure cleanup moved booking under services/booking and
made the root POM an aggregator; the earlier layout wording below is historical.
See [current structure](../architecture/service-structure.md).

## Objective and ownership

Deliver one vertical checkout flow across three independently runnable artifacts:
the existing booking application, a payment microservice and the provider
simulator. Keep booking at the repository root; add standalone builds under
services/payment/ and services/payment-simulator/. Each has its own entry point,
image and database credentials; services share neither runtime domain classes
nor database access. No parent-build reorganization is required.

Booking owns catalog/authentication/holds/inventory, checkout identity and saved
seat prices, public request-key mappings, durable handoff/refund commands,
observed payment summaries, irreversible booking/compensation decisions and
confirmed bookings. Catalog, authentication and reservation behavior is retained;
permanent booking allocation continues to integrate with reservation rules.

Payment owns checkout-level payment grouping, immutable amount/currency/deadline
binding, payment attempts and IDs, internal command idempotency, predecessor
relationships, provider HTTP integration, provider status reconciliation, refunds,
financial recovery leases/budgets and operator-action state.

Simulator owns its external-provider ledger, idempotent submit/status/refund,
irrevocable decline and test-only faults. It knows neither holds nor bookings.
Booking never calls the simulator directly. Payment never reads booking tables
or decides that a seat can be confirmed. Cross-service UUID references have no
database foreign keys; each API validates its own ownership/bindings.

## Authentication

Customer session cookies and CSRF remain solely at booking. Payment APIs accept
a configured booking service credential, not customer cookies or caller-selected
account identities. Credentials identify a permitted integration principal;
checkout groups/idempotency namespaces include that principal. Payment-to-provider
uses a different credential. Both are environment supplied and excluded from logs
and source. Missing/invalid credentials return 401 and unauthorized integration
operations return 403. Simulator fault controls remain disabled by default.

Local Compose uses its private network with loopback-only operator ports. A
deployment outside local Compose must protect credential-bearing HTTP with TLS.
No identity service, gateway, OAuth server or service mesh is introduced.

## Proposed APIs and request identities

Booking retains POST /api/v1/checkouts with {holdId} and account-scoped
Idempotency-Key: 201 for creation, 200 for replay/convergence. It saves a checkout
and initial handoff command atomically, returning PAYMENT_PENDING even if payment
is unavailable. GET checkout reports the last observed financial state, its
observation time and any pending handoff/operator action; it never invents a
decline because a dependency is unavailable.

POST /api/v1/checkouts/{id}/payment-attempts accepts {previousPaymentId} plus an
account-scoped key. It creates a durable attempt-request resource, not a financial
attempt locally: 202 for a new request, 200 for replay/convergence, stable Location
/api/v1/checkouts/{id}/payment-attempt-requests/{requestId}. Owner-only GET of that
resource discovers its handoff status and paymentId once accepted. Old request
replay returns that original request/payment, not the current generation. This
deliberately revises the earlier synchronous 201-attempt response contract.

Booking keys bind to operation, checkout and predecessor (or hold for checkout
creation). Changed input returns 409. A unique local predecessor handoff fences
concurrent try-again requests before HTTP. The booking transaction verifies an
authenticated terminal-decline observation, current predecessor, active/unreleased
hold and seat pointers under locks. Once accepted, an immutable command ID and
original hold deadline survive all network retries. A pending handoff blocks
another attempt request even before its paymentId is known.

Payment internal routes:

| Route | Contract |
| --- | --- |
| POST /internal/v1/checkouts/{checkoutId}/attempts | Idempotency-Key=durable booking command ID; body contains previousPaymentId (null initially), amountMinor, currency and original holdDeadline; 201 new payment or 200 replay/converged successor |
| GET /internal/v1/checkouts/{checkoutId} | Authoritative current payment, status/version, immutable terms and recovery attention |
| GET /internal/v1/payments/{paymentId} | Owned-integration payment status and binding, including historical attempts |
| POST /internal/v1/payments/{paymentId}/refunds | Idempotency-Key=durable refund command ID; validates checkout binding, creates/replays one full refund; 202 new accepted work, 200 replay |
| GET /internal/v1/payments/{paymentId}/refund | Durable full-refund status, including pending/attention |

Payment command keys are scoped by integration principal and operation, with
canonical full-input binding. Its transaction creates the checkout group (first
attempt only), the payment ID and the key result together. Later submissions must
match the saved amount/currency/deadline. Reusing a key with changed input returns
409; mismatched checkout/predecessor and ineligible successor creation return 409.
Integration-scoped missing resources return 404. Validation errors return 400.
Transient local SQL failures return retryable 503. Errors never prove that an
earlier uncertain submission did not commit.

## Retry and stale-work guarantees

Payment generates every new durable payment ID before provider submission. The
provider ID can equal it for this simulator. Transport retries at either boundary
reuse their existing command/payment ID. Different commands naming the same
declined predecessor converge on its one successor. Persist mappings for all
converging command keys. Database constraints enforce one successor per predecessor
and one unresolved attempt per integration/checkout. Only a current confirmed
DECLINED attempt may advance; timeout, unknown, success, refund and operator-action
states cannot. Decline is irrevocable at the provider and payment service.

Payment checks the unchanged deadline before accepting a new attempt; replay of
an already accepted command remains possible after expiry. Booking is authoritative
for inventory time and eligibility. Payment trusts booking's service-authenticated
eligibility decision; release/expiry can occur after that decision and are handled
by compensation. Independent clocks are not assumed perfectly synchronized.

Booking applies only matching checkout/payment IDs and non-regressing observation
versions. Terminal observations cannot be downgraded. Payment similarly checks
current attempt and allowed transitions before applying provider responses. Old
commands/results cannot create another generation or repeat a booking/refund.
No retry changes the hold or checkout deadline.

## Transaction boundaries and compensation

1. Booking transaction checks ownership/hold/seats, saves immutable prices and
   durable payment handoff. No HTTP while inventory is locked.
2. Booking dispatcher calls payment outside a transaction. Payment commits its
   attempt/idempotency records before provider HTTP.
3. Payment's worker submits/queries the simulator outside its own transactions,
   then commits its financial result locally.
4. Booking polls payment and, in a new local transaction, rechecks current attempt,
   fresh post-lock database time, release and seat pointers. Either create one
   permanent booking or persist irreversible REFUND_REQUIRED plus a refund command.
5. Booking dispatches that command. Payment persists refund work before calling
   the simulator, reconciles it and exposes status for booking to observe.

The booking database atomically decides CONFIRMED versus REFUND_REQUIRED. Once
compensation is selected, late success/replay cannot subsequently confirm seats.
Payment never refunds merely because booking is unreachable or a status poll
times out: booking may already have committed confirmation. It refunds only an
authenticated idempotent instruction produced by booking's durable decision.
No distributed database transaction, generic saga engine or Kafka is needed.

## Recovery and local setup

Both booking handoff/status recovery and payment financial recovery have their
own durable work records, short leases, two-second per-request HTTP timeouts,
1/2/4/8/10-second backoff and proposed two-minute automatic budgets per unresolved
phase. Bound work claimed per tick. Exhaustion records ACTION_REQUIRED with age,
checkout/request/payment/refund correlation and a service-specific resume runbook.
It does not clear the unresolved guard. Operator resume reuses existing IDs.
These are test targets, not end-to-end or arbitrary-backlog guarantees.

Compose runs booking, payment and simulator plus three PostgreSQL containers,
with separate volumes/users/passwords. Only booking is customer-facing. All can
restart independently, and booking catalog/auth/holds remain usable during payment
outage. Health dependencies must not prevent booking from starting solely because
payment or simulator is down. HTTP API versioning is explicit; no cross-service
table reads or shared persistence entities. Propagate request IDs and business
identities in structured logs. CI builds artifacts and runs the full topology.

## Existing local work and migration

Existing feat/checkout changes remain uncommitted. Read-only inspection on
12 November found local schema V5, one SUCCEEDED attempt, one confirmed booking
and no unresolved attempts. Do not edit applied V1-V5 checksums or reset volumes.

Use forward booking V6 migration and payment-owned V1 migrations. A small,
reviewed cutover procedure exports legacy payment facts under booking ownership,
imports them under payment ownership preserving IDs/terms/outcomes, verifies the
provider binding, leaves booking only an observed summary, then removes legacy
financial tables/foreign keys after verification. Disable the old worker before
cutover. One-time migration tooling uses each owner's credentials separately;
running services never receive each other's database credentials. Preserve
existing accounts, sessions, holds, inventory, booking and provider ledger.
Fresh-start and existing-V5 upgrade paths both require tests. No generic data
migration framework or new migration service is included.

## Affected files and completion checks

Refactor root CheckoutController/Service/Repository/Response, replace payment/
provider integration with a payment-service HTTP client plus booking handoff/status
worker, and add booking V6. Preserve catalog/auth and reservation implementation
apart from already-required permanent-booking integration. Move financial logic,
attempt/refund constraints and migrations into services/payment/. Move the
simulator entry point/build/migrations into services/payment-simulator/. Remove
the root --simulator launch mode once standalone builds work. Update Compose,
environment examples, Docker builds, CI/smoke, API JavaDoc, ADR and recovery docs.
Keep existing documentation synchronization edits.

Required tests: independent databases and denied foreign database access; customer
cookies/invalid service tokens rejected internally; changed-key/input and purchase
binding rejection; eight-way same/different-key retry races through booking and
directly at payment; immutable decline and one unresolved payment; unknown handoff
or provider result blocks successors; dropped payment-service acceptance response;
dropped simulator acceptance/refund response; independent service restarts at each
commit boundary; stale/out-of-order observations; post-lock expiry, release and
replacement races; one booking or one full refund; booking committed then crashed
cannot cause an autonomous refund; temporary outage recovery and visible exhausted
work; preserved deadlines/prices and existing V5 data; baseline reservation
regression and full-topology container smoke. Tests inspect only their owned
fixture databases and cross-service business behavior through APIs.

Excluded: customer cancellation/history, live availability/UI, callbacks, Kafka,
gateways, discovery infrastructure, Kubernetes, service mesh, real payments and
cloud provisioning. Kafka stays planned for the later confirmation workflow.
