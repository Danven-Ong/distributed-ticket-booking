# System design

Customers choose specific seats for a performance. Competing requests must never
sell the same seat twice, and purchases must complete or recover across crashes,
retries and lost messages without losing financial identities.

**Status:** Catalog publication, holds, allocation, finalization, cancellation,
payments and refunds run over Kafka. Payment keeps HTTP only to the provider and for
read-only diagnostics. Reporting projects Booking and Payment facts into its own
database and serves a protected report. The [API reference](api.md) documents
implemented endpoints.

Non-goals: real charges, card storage or notifications; partial cancellation,
transfer or dynamic pricing; editing published Catalog data; production HA on the
local single-broker stack.

## Architecture

```mermaid
flowchart LR
    C[Customer] -->|HTTP| B[Booking saga coordinator]
    B <-->|Commands and results| K[Kafka]
    K <-->|Allocation commands and results| I[Inventory]
    K <-->|Financial commands and results| P[Payment]
    P <-->|HTTP| S[Provider simulator]
    K -->|Booking and payment facts| R[Reporting]
    B -->|Authenticated live reads| I
    B --> BDB[(Booking DB)]
    I --> IDB[(Inventory DB)]
    P --> PDB[(Payment DB)]
    R --> RDB[(Reporting DB)]
    S --> SDB[(Provider DB)]
```

| Component | Responsibility | Transport |
| --- | --- | --- |
| Booking | Customer APIs, Catalog/Auth, purchase terms, bookings and saga coordination | Customer HTTP; Kafka; authenticated Inventory reads |
| Inventory | Holds, expiry, allocation, finalization and release | Kafka; authenticated HTTP reads |
| Payment | Financial attempts, refunds and provider reconciliation | Kafka; provider HTTP; read-only diagnostic HTTP |
| Reporting | Independent booking and cash-flow projections; never authorizes work | Kafka facts; writes only quarantine diagnostics |
| Provider simulator | Idempotent simulated charges and refunds | Authenticated HTTP |

Each process owns its database and migrations. There is no cross-service SQL or
shared persistence model; cross-service IDs are references, not foreign keys.

## Data models

Essential columns only (`PK` primary key, `FK` local foreign key, `UK` unique key).
Exact SQL: [Booking](../services/booking/src/main/resources/db/migration),
[Inventory](../services/inventory/src/main/resources/db/migration),
[Payment](../services/payment/src/main/resources/db/migration),
[Reporting](../services/reporting/src/main/resources/db/migration),
[provider](../services/payment-simulator/src/main/resources/db/simulator).

### Booking

`hold_id` and `payment_id` reference Inventory and Payment. Purchase membership
is history, not current seat ownership.

```mermaid
erDiagram
    ACCOUNT ||--o{ CHECKOUT : ""
    OCCURRENCE ||--o{ SEAT : ""
    OCCURRENCE ||--o| PUBLICATION : ""
    OCCURRENCE ||--o{ CONFIRMED_BOOKING : ""
    CHECKOUT ||--|{ CHECKOUT_SEAT : ""
    CHECKOUT ||--o| CONFIRMED_BOOKING : ""
    CONFIRMED_BOOKING ||--|{ BOOKED_SEAT : ""
    SEAT ||--o{ BOOKED_SEAT : ""
    CONFIRMED_BOOKING ||--o| CANCELLATION : ""
    CHECKOUT ||--o{ SAGA_OPERATION : ""
    ACCOUNT {
        uuid id PK
        varchar username UK
    }
    OCCURRENCE {
        uuid id PK
        text title
        timestamptz starts_at
    }
    SEAT {
        uuid occurrence_id PK,FK
        uuid id PK
        varchar label
        bigint price_minor
    }
    PUBLICATION {
        uuid occurrence_id PK,FK
        bigint version
        text content_hash
        text status
    }
    CHECKOUT {
        uuid id PK
        uuid owner_id FK
        uuid hold_id UK
        bigint amount_minor
        timestamptz deadline
    }
    CHECKOUT_SEAT {
        uuid checkout_id PK,FK
        uuid seat_id PK
        bigint price_minor
    }
    CONFIRMED_BOOKING {
        uuid id PK
        uuid checkout_id FK,UK
        uuid occurrence_id FK
    }
    BOOKED_SEAT {
        uuid booking_id PK,FK
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
    }
    CANCELLATION {
        uuid id PK
        uuid booking_id FK,UK
        timestamptz cancelled_at
    }
    SAGA_OPERATION {
        uuid operation_id PK
        uuid checkout_id FK
        text binding
        text outcome
    }
```

### Inventory

One allocation row per occurrence/seat points to its current hold or purchase
(nullable, mutually exclusive). Historical membership survives release and resale.

```mermaid
erDiagram
    CATALOG ||--o{ HOLD : ""
    CATALOG ||--o{ ALLOCATION : ""
    HOLD ||--|{ HOLD_SEAT : ""
    HOLD ||--o{ PURCHASE_SEAT : ""
    HOLD_SEAT ||--o| PURCHASE_SEAT : ""
    HOLD_SEAT o|--o| ALLOCATION : ""
    PURCHASE_SEAT o|--o| ALLOCATION : ""
    CATALOG {
        uuid occurrence_id PK
        bigint version
        text content_hash
    }
    HOLD {
        uuid id PK
        uuid occurrence_id FK
        uuid owner_id
        uuid booking_id UK
        uuid checkout_id UK
        uuid payment_id UK
        timestamptz expires_at
    }
    HOLD_SEAT {
        uuid hold_id PK,FK
        uuid occurrence_id PK,FK
        uuid seat_id PK
        bigint price_minor
    }
    PURCHASE_SEAT {
        uuid booking_id PK,FK
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
        uuid hold_id FK
    }
    ALLOCATION {
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
        uuid hold_id FK
        uuid booking_id FK
    }
    OPERATION {
        uuid id PK
        uuid owner_id
        text kind
        text binding
        text result
    }
```

### Payment

At most one unresolved attempt per client/checkout; refund status lives on the attempt.
The provider simulator keeps its own payment ledger.

```mermaid
erDiagram
    PAYMENT_CHECKOUT ||--o{ ATTEMPT : ""
    ATTEMPT ||--o| REFUND : ""
    PAYMENT_CHECKOUT {
        text client_id PK
        uuid checkout_id PK
        bigint amount_minor
        timestamptz hold_deadline
    }
    ATTEMPT {
        uuid id PK
        text client_id FK
        uuid checkout_id FK
        uuid previous_payment_id FK,UK
        varchar status
    }
    REFUND {
        uuid id PK
        uuid payment_id FK,UK
    }
```

### Reporting

Current state per checkout and payment, each row stamped with its fact version and a
SHA-256 of the fact bytes. Payments reference checkouts without a foreign key, so a
payment fact may arrive first.

```mermaid
erDiagram
    CHECKOUT_PROJECTION {
        uuid checkout_id PK
        uuid occurrence_id
        varchar resolution
        bigint version
        char body_hash
    }
    PAYMENT_PROJECTION {
        uuid payment_id PK
        uuid checkout_id
        bigint captured_minor
        bigint refunded_minor
        bigint version
        char body_hash
    }
    SOURCE_STATUS {
        varchar source PK
        timestamptz last_applied_at
        timestamptz last_processed_at
    }
```

## Core flows

### Catalog publication

```mermaid
sequenceDiagram
    actor Operator
    participant B as Booking
    participant K as Kafka
    participant I as Inventory
    Operator->>B: Publish occurrence (bearer HTTP)
    B->>B: Freeze Catalog and commit publication plus outbox
    B-->>Operator: 202 with stable status URL
    B->>K: CatalogPublished
    K->>I: Deliver snapshot
    I->>I: Commit receipt, installation and result outbox
    I->>K: CatalogInstallationResult (version, hash, outcome)
    K->>B: Deliver installation result
    B->>B: Commit receipt and matching readiness result
    Operator->>B: Poll publication status (bearer HTTP)
    B-->>Operator: PUBLISHING, INVENTORY_READY or REJECTED
```

Publishing is explicit and freezes the occurrence and seats; there is no edit or
unpublish. A matching installed version/hash makes the occurrence eligible for holds.

### Holds and live reads

```mermaid
sequenceDiagram
    actor Customer
    participant B as Booking
    participant K as Kafka
    participant I as Inventory
    Customer->>B: Request hold (HTTP, idempotency key)
    B->>B: Save pending operation and command
    B-->>Customer: Accepted operation, not a reserved seat
    B->>K: CreateHold (original timestamp and binding)
    K->>I: Deliver hold command
    I->>I: Check installed Catalog binding, command age and seats under lock
    I->>I: Commit hold or rejection plus result outbox
    I->>K: HoldAccepted or HoldRejected
    K->>B: Deliver durable hold result
    Customer->>B: Read hold or availability (HTTP)
    B->>I: Authenticated live read
    I-->>B: State, asOf and Catalog version
    B-->>Customer: Observed Inventory state
```

Inventory reserves all 1–6 seats or none. Commands older than 30 seconds are
rejected. The deadline is set once, at min(decision + 300 s, request + 298 s, event
start), and retries never extend it. Live reads return 503 while Inventory is down.

### Checkout and finalization

The payment request and its `RequestPayment` commit together. Acceptance saves work;
capture arrives as a versioned `PaymentStateChanged`. Booking ignores versions it has
already applied, so delayed or duplicate results cannot move a checkout backwards.

```mermaid
sequenceDiagram
    participant B as Booking
    participant K as Kafka
    participant P as Payment
    participant S as Provider simulator
    participant I as Inventory
    B->>I: Read owned hold and Catalog binding (HTTP)
    I-->>B: Authoritative hold observation
    B->>B: Save purchase terms and payment command
    B->>K: RequestPayment
    K->>P: Deliver payment command
    P->>P: Save attempt and financial identity
    P->>K: PaymentAccepted
    K->>B: Deliver acceptance (not capture)
    P->>S: Charge or query status (HTTP, stable financial ID)
    S-->>P: Authoritative financial outcome
    P->>K: PaymentStateChanged (SUCCEEDED)
    K->>B: Deliver financial success
    B->>K: FinalizeAllocation
    K->>I: Deliver finalization command
    I->>I: Lock and verify owner, hold, seats and deadline
    I->>I: Commit purchase allocation and accepted result
    I->>K: FinalizationAccepted
    K->>B: Deliver accepted result
    B->>B: Confirm booking
```

A definitive finalization rejection after payment starts a [refund](#refunds); a
missing result stays pending and is reconciled. Only a confirmed decline permits
another payment attempt within the original deadline.

### Cancellation

```mermaid
sequenceDiagram
    participant B as Booking
    participant K as Kafka
    participant I as Inventory
    B->>B: Save CANCELLING and cancellation command
    B->>K: CancelAllocation
    K->>I: Deliver cancellation command
    I->>I: Lock original allocation and check event cutoff
    I->>I: Commit allocation release and accepted result
    I->>K: CancellationAccepted
    K->>B: Deliver accepted result
    B->>B: Commit CANCELLED and refund command
```

Inventory checks the cutoff under lock using database time. Rejection leaves the
booking `CONFIRMED`; an unknown result stays `CANCELLING`.

### Refunds

Booking's refund decision and its `RequestRefund` commit together, keyed by a stable
refund command ID. An owed refund is never rejected for the hold deadline.

```mermaid
sequenceDiagram
    participant B as Booking
    participant K as Kafka
    participant P as Payment
    participant S as Provider simulator
    B->>K: RequestRefund (saved command)
    K->>P: Deliver refund command
    P->>P: Save refund against original financial identity
    P->>K: RefundAccepted (not completion)
    P->>S: Refund or query status (HTTP, stable refund ID)
    S-->>P: Authoritative refund outcome
    P->>P: Commit refund outcome and result outbox
    P->>K: PaymentStateChanged (REFUNDED)
    K->>B: Deliver refund result
    B->>B: Record refund progress
```

Unknown provider outcomes stay pending and are reconciled with the same identities.
Refund delay never reverses an accepted cancellation.

## Kafka contracts

Schemas and examples are in [`contracts/v1/`](../contracts/v1). Snapshot hashes are
SHA-256 over canonical UTF-8 JSON.

| Stream | Producer → consumer | Key |
| --- | --- | --- |
| Catalog publication / installation result | Booking ↔ Inventory | Occurrence ID |
| Hold commands / results | Booking ↔ Inventory | Hold ID |
| Purchase allocation commands / results | Booking ↔ Inventory | Checkout ID |
| Payment commands / results | Booking ↔ Payment | Checkout ID |
| Checkout facts (`booking.facts.v1`, every version retained) | Booking → Reporting | Checkout ID |
| Payment facts (`payment.facts.v1`, every version retained) | Payment → Reporting | Payment ID |

Envelopes carry message/operation IDs, schema version, producer, aggregate sequence,
correlation/causation and source time. Commands bind owner, terms and related
identities; reusing an identity with changed terms is a conflict. Local Kafka has
one broker and three partitions per topic.

Payment saves an outcome for every financial command, including definitive
rejections, so retries replay it, even after the hold deadline. It emits one
`PaymentStateChanged` per stored version change, never for unchanged provider polls.
`GetPaymentOperationStatus` is read-only; absent work is `UNKNOWN`, never a rejection.
Payment and Inventory commands for one checkout use separate sequences, so neither
consumer sees gaps from the other's stream.

Facts carry complete current state, staged in the same transaction as each change:
Booking on checkout creation and every resolution change, Payment on attempt
creation and every stored version change, with Payment's captured and refunded
amounts (cash flow, not revenue). Their sequence is a per-key version. Consumers keep
the highest version per key, ignore exact duplicates and older versions, quarantine
different content at the same version, and never wait for gaps. Fact topics keep
every version (no compaction, no time or size expiry), so a rebuild replays the full
history and never depends on publication order. Storage and rebuild time grow with
history; finite retention first needs a tested snapshot/bootstrap design. Booking V12
and Payment V3 backfill version 1 for existing data. The relay publishes coordination
messages before facts, so a fact backlog never delays a workflow. No service
coordinates from facts.

The relay keeps per-stream order within one relay, not across instances. A relay that
pauses past its 30-second lease cannot acknowledge the row, but its send can still
land after a successor has published newer versions. Workflow consumers skip such
duplicates by receipt, or by the pruned-through watermark once the receipt has expired
(see retention below); fact consumers ignore them by version.

Reporting (group `reporting-projections-v1`) applies each fact in one transaction
with a version-fenced upsert: a higher version replaces the row, while an older version
or the exact bytes already stored are ignored and counted. Different bytes at the stored
version, or a newer version that changes an immutable field (checkout occurrence,
amount, seats, creation time; payment checkout and amount), are quarantined. Reporting
uses no receipts or stream positions, because a quarantined version must never block
the versions after it.

Reports are computed at read time in one repeatable-read snapshot: checkout counts and
payment sums are aggregated separately per occurrence, then joined, so several attempts
never multiply a booking. A payment whose checkout fact has not arrived is reported as
unattributed. A lag sampler compares each fact topic's end offsets with the group's
committed offsets every 5 s: a source is STALE without a recent sample or when behind for
over 30 s, and REBUILDING from a fresh database or rebuild until both sources catch up.
Freshness describes the data, not projector liveness; listener health is not yet part of
readiness. The [offline rebuild](../scripts/README.md#reporting-rebuild) resets the group to the
earliest offsets before truncating, so an interrupted rebuild replays harmlessly.

## Reliability patterns

**Outbox and idempotent consumers.** Each service commits business changes, receipts
and outgoing messages in one transaction. Spring Kafka listeners commit the offset
only after the database commit. A failure pauses and retries only its partition, with
no skip on exhaustion. A separate relay publishes stored bytes in bounded batches.
The outbox, receipt and quarantine SQL, the relay, Kafka transport settings and
partition retry live in the shared [`libs/kafka-messaging`](../libs/kafka-messaging)
library. It runs against each service's own `messaging` schema; each service still owns
those tables and migrations, its contracts, validation and handlers, and runs its own
relay. Fact streams listed in `messaging.deferred-streams` are claimed after workflow
messages.

**Quarantine.** Malformed, unsupported or conflicting messages are stored in
`messaging.quarantine` with raw bytes, key and source coordinates. An operator replays a
row through the service's own listener path, even after Kafka deleted the original, or
resolves it with a reason; diagnostics count unresolved rows. Fact gaps never block.
See [message repair](../scripts/README.md#message-repair).

**Per-stream parking.** Workflow messages apply strictly in sequence per stream (one
producer, one aggregate). A message whose predecessor is missing first retries at its
offset. Once the gap has lasted 30 seconds (`MESSAGING_PARKING_GAP_GRACE`), the record is
copied to `messaging.parked_message` and its offset advances, so unrelated aggregates on
the same partition keep flowing; later messages of that stream park behind it. When the
predecessor is applied, live or by quarantine replay, a maintenance worker applies the
parked messages in sequence order through the same receipt-and-effect path. No sequence
is skipped. A parked message holds no receipt until it is applied; one that fails
validation on its turn moves to quarantine and its stream keeps waiting. Errors that are
not gaps (a database outage, an unexpected exception) still retry at the offset.

**Lost sequences.** A message Kafka deleted before its consumer read it leaves a gap no
replay can fill. The operator tooling checks the producer's outbox: if it still holds the
original, marking that row unsent makes the relay send the same bytes again, and the
stream drains as for any late message. Only when the original is gone everywhere may an
operator file a `messaging.lost_sequence` request; the consumer decides it under the
stream lock (position exactly one short, a later message parked, gap older than 15
minutes, no unresolved quarantine row that could be the message) and moves the stream
past that one sequence. A copy of an acknowledged sequence arriving later is quarantined,
before and after receipt cleanup. See
[parked streams](../scripts/README.md#message-repair).

**Start positions.** Consumers never choose where to start (`auto.offset.reset=none`);
`ConsumerPositionGuard` decides on every assignment, ahead of Spring's own handling,
using `messaging.consumer_start`. A partition with neither a committed offset nor a
start record is new: the guard commits the log start, then records it. A committed
offset with no record (consumed before the guard existed) is adopted. A partition the
group has consumed whose saved position is gone, or whose position is below the log start
because Kafka deleted unread records, is refused: paused where it is, logged at ERROR and
reported DOWN by the `messagingListener` health indicator, while the other partitions
keep flowing. Nothing is skipped silently; an operator acknowledges the loss with
[`messaging-offsets.ps1`](../scripts/README.md#consumer-positions). The indicator is not
part of readiness, so a refused partition never takes a service out of rotation. The
broker keeps committed offsets for 30 days (`offsets.retention.minutes`), longer than any
record lives, so a stopped service's position outlasts its unread records.

**Retention.** Each service's maintenance thread deletes expired messaging history in
bounded batches (every 10 minutes by default):

| Data | Kept | Why |
| --- | --- | --- |
| Published outbox rows | 21 days after publication | A workflow record can live about 14 days in Kafka; the outbox copy stays 7 days longer so a record deleted unread can be resent |
| Receipts | 15 days after processing | Workflow topics keep 7 days and roll segments every 7, so Kafka can redeliver a record for about 14 days |
| Receipts from before V13/V3/V4 | Forever | They carry no stream, so cleanup cannot account for them; a finite set |
| Stream positions, outgoing sequences | Forever | They stop an old sequence from applying again; one row per aggregate |
| Operation and request records | Forever | Re-sent operations converge by operation ID with new message IDs, at any age; financial audit |
| Fact topics | Forever | A rebuild replays full history; finite retention needs a snapshot/bootstrap first |
| Resolved quarantine rows | 30 days after resolution (Reporting: forever) | Unresolved rows are never deleted; a Reporting rebuild would re-quarantine a pruned poison fact as new |
| Applied or discarded parked rows | 30 days after resolution | Waiting rows are never deleted; they are the only copy once Kafka expires the record |
| Consumer start records | Forever | One row per group and partition; they tell a new partition from one whose position was lost |
| Lost-sequence requests | Forever | The audit record of each acknowledged loss; a late copy of that sequence is quarantined at any age |
| Committed consumer offsets (broker) | 30 days without a commit | Longer than any record lives, so an idle group's position never expires before its unread data |

No receipt window can outlast a relay that paused past its lease and re-sends later.
When receipts are pruned, the stream's `receipts_pruned_through` advances in the same
transaction. An old sequence at or below it with no retained receipt is skipped and
counted (`expired_duplicate_count`) instead of being quarantined. A different message
at such a sequence is skipped the same way, because its original bytes are gone;
while the original receipt is retained, a conflict is still quarantined. The upgrade
records each stream's applied sequence as `legacy_through`: sequences up to it keep
their pre-upgrade receipts, so a different message there is always quarantined. New
receipts must carry their stream, which fences out previous service versions (see the
[upgrade](../scripts/README.md#messaging-retention-upgrade)).

**Saga recovery.** Booking reconciles stalled operations with their original IDs:
up to 24 status queries, then ACTION_REQUIRED. If that attention only records Booking
giving up waiting, a later authoritative Payment answer (succeeded, declined or refunded,
at least as new as the last one seen) clears it and the saga continues, for example after
a lost result is restored; attention for an inconsistency stays until a person acts. A
missing response or NOT_FOUND never proves failure, so compensation needs a durable
acceptance or definitive rejection.
Stale results cannot release replacement allocations, and only Payment reconciles
provider uncertainty.

**Security.** Kafka uses per-service SASL identities and topic/group ACLs on loopback
ports, unencrypted and unsuitable for Internet use. Service HTTP reads use scoped
bearer tokens; customer APIs use sessions and CSRF protection.

## Testing

JUnit/Testcontainers runs real PostgreSQL, Kafka and independent service processes,
covering races, duplicates, outages, restarts and migrations. Each service owns its
focused tests; older cross-service scenarios still live in Booking's integration tests.
[CI](../.github/workflows/ci.yml) adds the fast system tests, container smokes, Kafka ACL
checks and dependency/image scans. See [verification](../README.md#verification).

**System tests.** [`system-tests`](../system-tests) treats the services as black boxes:
it starts the five built jars as processes against one PostgreSQL and one Kafka
container, drives them over HTTP and checks them against each service's own database.
`-Psystem-tests` runs the fast suite (about 5 minutes, in CI): a crash at each of four
messaging crash points, quarantine replay draining a parked stream, a consumer refusing
a partition whose unread records were deleted (then the lost stream resent or
acknowledged), and a Reporting outage. Crash points
(`messaging.crash-point`) and the test defect (`messaging.reject-key`) are inert unless
set; no deployment sets them.

**Acceptance.** `-Pacceptance` runs the timed scenarios, each on a fresh stack, and writes
per-second samples to `.cache/acceptance/`. Measured on a single broker on a 16 GB
laptop, service heaps 256 MB, three runs each (worst of three shown):

| Scenario | Target | Measured (worst of three) |
| --- | --- | --- |
| A1 crash at each of four messaging points, holds and payments | Converges, no duplicates | All 8 converged within 2.6 s of restart; a relay crash puts the message on Kafka twice (resent after its 30 s lease), applied once |
| A2 Kafka paused 60 s under 1 checkout/s | Drained within 30 s of unpause; admitted checkouts terminal within 120 s | Drained 25.1 s after unpause; all 45 admitted checkouts confirmed by 24.0 s; 35 holds requested early rejected `COMMAND_TOO_OLD` |
| A3a Payment stopped 60 s, 10 checkouts in flight | Pending, no refund; terminal within 60 s of restart | All pending, no refunds; all confirmed 6.6 s after restart |
| A3b Inventory stopped 60 s, holds and 5 finalizations in flight | Expired holds rejected, never stale; finalizations complete | Finalizations held `FINALIZATION_PENDING`, confirmed 3.0 s after restart; early holds rejected, late holds allocated on fresh time |
| A3c Reporting stopped during 30 checkouts | Checkouts unaffected; caught up within 30 s | All confirmed (p95 2.5 s); reconciled 1.2 s after restart |
| A4 120 checkouts in 20 s, 20 cancelled, 3 already reconciling | All terminal within 120 s of the last submission | All terminal by 55.0 s; p50 43.2 s, p95 52.8 s; Booking outbox peak 352 (oldest 50.2 s); drained 0.6 s after |
| A6 Reporting after A4, then offline rebuild | Equal to Booking and Payment before and after | Exact (103 confirmed, 20 cancelled, captured and refunded amounts); FRESH 5.0 s after the rebuild restart |
| A5 quarantined command, parked successors, replay (fast suite) | Unrelated traffic within grace + 10 s; replay drains in order | Unrelated checkout applied in 29 ms; replay drained the parked successors in sequence |
| A7 records deleted unread (fast suite), two variants | Partition refused, health DOWN, others flow; reset resumes; the lost stream is settled by Resend or AcknowledgeLost | As targeted; Kafka lost two results of the checkout; resending them from Payment's outbox, or (outbox cleaned) acknowledging each lost, drained the parked results: CONFIRMED, one charge |

No run found a duplicate allocation, charge, refund or receipt.

Inventory refuses a hold command older than 28 seconds, so outages longer than that
reject the holds requested early in them (`COMMAND_TOO_OLD`) rather than allocate late.
Booking's relay is the slowest publisher (14-17 records/s on this machine), so under a
burst its outbox, not Kafka or the consumers, sets latency. A workflow message Kafka
deletes unread leaves its aggregate's later messages parked until an operator resends it
from the producer's outbox or, once that copy is gone too, acknowledges it lost
([consumer positions](../scripts/README.md#consumer-positions)).
