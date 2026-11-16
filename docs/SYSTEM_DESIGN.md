# System design

M4 target design, shown assuming migration is complete. Implementation is in
progress: only Catalog publication/readiness currently uses Kafka; Booking still
allocates seats and calls Payment over HTTP. Purchase message names below are
proposed contracts. The [API reference](api.md) documents implemented endpoints.

## Table of contents

1. [Project overview](#project-overview)
2. [Goals and non-goals](#goals-and-non-goals)
3. [Scope](#scope)
4. [System architecture](#system-architecture)
5. [Data ownership](#data-ownership)
6. [Data models](#data-models)
7. [Core flows](#core-flows)
8. [Kafka contracts](#kafka-contracts)
9. [Design patterns](#design-patterns)
10. [API and local development](#api-and-local-development)
11. [Testing and CI](#testing-and-ci)
12. [Future work](#future-work)

## Project overview

Customers choose specific seats for a performance. During a sale, competing requests
must never sell the same seat twice. The system combines authoritative Inventory
transactions with a durable Booking saga and independently recoverable payments.

## Goals and non-goals

### Goals

- Prevent overselling while reserving 1–6 selected seats atomically.
- Complete or recover purchases across service crashes, retries and lost messages.
- Preserve financial identities, purchase history and safe cancellation/refund outcomes.
- Give each service clear data ownership and use Kafka for durable workflow delivery.
- Rebuild Reporting independently without repeating operational work.
- Verify correctness with real databases, Kafka and independent service processes.

### Non-goals

- Real charges, card storage, email or SMS.
- Partial cancellation, ticket transfer/resale, dynamic pricing or live rescheduling.
- Unrestricted Catalog editing after publication.
- A browser frontend or production-HA claim for the local single-broker stack.

## Scope

Three core services—Booking, Inventory and Payment—plus a Reporting worker and
provider simulator. Catalog/Auth remain Booking modules. Tickets use SGD and
assigned seats; holds expire within five minutes or at event start. Eligible
whole-booking cancellation receives a full refund.

## System architecture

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

Customer/provider boundaries use HTTP. Kafka carries internal workflow commands,
results and business facts; authenticated Inventory reads remain synchronous.

## Data ownership

| Component | Responsibility | Transport |
| --- | --- | --- |
| Booking | Customer APIs, Catalog/Auth, purchase terms, bookings and durable saga coordination | Customer HTTP; Kafka commands/results; authenticated Inventory reads |
| Inventory | Holds, expiry, allocation, finalization and release | Kafka commands/results; authenticated HTTP reads |
| Payment | Financial attempts, refunds and provider reconciliation | Kafka commands/results; provider HTTP |
| Reporting | Independent, rebuildable business projections | Kafka business facts; protected HTTP reads |
| Provider simulator | Idempotent simulated charges and refunds | Authenticated HTTP |

Each process owns its database and migrations; no cross-service SQL or shared
persistence entities. The [README](../README.md#architecture) gives the high-level view.

## Data models

Essential columns only. `PK` = primary key, `FK` = local foreign key,
`UK` = unique key; multiple PK fields form one composite key. Cross-service IDs
are references, not foreign keys. These diagrams show the M4 model; Inventory
allocation, Booking saga extensions and Reporting still need migrations.
Lines show parent/child relationships and cardinality. Composite foreign-key
mappings are listed below the diagrams.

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

| Child foreign key | Referenced key |
| --- | --- |
| `BOOKED_SEAT.(booking_id, occurrence_id)` | `CONFIRMED_BOOKING.(id, occurrence_id)` |
| `BOOKED_SEAT.(occurrence_id, seat_id)` | `SEAT.(occurrence_id, id)` |

### Inventory

Proposed allocation model alongside the installed Catalog. One allocation row per
occurrence/seat tracks its current hold or purchase; historical membership survives release.

```mermaid
erDiagram
    CATALOG ||--o{ HOLD : ""
    CATALOG ||--o{ ALLOCATION : ""
    HOLD ||--|{ HOLD_SEAT : ""
    HOLD_SEAT o|--o| ALLOCATION : ""
    CATALOG {
        uuid occurrence_id PK
        bigint version
        text content_hash
    }
    HOLD {
        uuid id PK
        uuid occurrence_id FK
        uuid owner_id
        timestamptz expires_at
    }
    HOLD_SEAT {
        uuid hold_id PK,FK
        uuid seat_id PK
    }
    ALLOCATION {
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
        uuid hold_id FK
        uuid booking_id
    }
    OPERATION_OUTCOME {
        uuid operation_id PK
        text binding
        text outcome
        bigint state_version
    }
```

| Child foreign key | Referenced key |
| --- | --- |
| `ALLOCATION.(hold_id, seat_id)` | `HOLD_SEAT.(hold_id, seat_id)` |

`booking_id` is external. The hold reference is nullable; hold and booking pointers
are mutually exclusive.

### Payment

`checkout_id` is an external identity within Payment's local checkout binding.
At most one unresolved attempt is allowed per client/checkout; refund status lives
on the attempt.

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

| Child foreign key | Referenced key |
| --- | --- |
| `ATTEMPT.(client_id, checkout_id)` | `PAYMENT_CHECKOUT.(client_id, checkout_id)` |
| `ATTEMPT.(client_id, checkout_id, previous_payment_id)` | `ATTEMPT.(client_id, checkout_id, id)` |

### Reporting

Proposed projections. Contributions deduplicate business facts; a generation
isolates rebuilds. Occurrence IDs are external references.

```mermaid
erDiagram
    CONTRIBUTION {
        uuid generation_id PK
        text producer PK
        text fact_type PK
        uuid fact_id PK
        uuid occurrence_id
        bigint amount_minor
    }
    OCCURRENCE_SUMMARY {
        uuid generation_id PK
        uuid occurrence_id PK
        bigint confirmed_count
        bigint cancelled_count
        bigint captured_minor
        bigint refunded_minor
    }
```

### Provider simulator

```mermaid
erDiagram
    PAYMENT_LEDGER {
        uuid id PK
        bigint amount_minor
        varchar currency
        timestamptz deadline
        varchar status
    }
```

Exact SQL, including sessions, idempotency keys, messaging and recovery fields:
[Booking](../services/booking/src/main/resources/db/migration),
[Inventory](../services/inventory/src/main/resources/db/migration),
[Payment](../services/payment/src/main/resources/db/migration),
[provider](../services/payment-simulator/src/main/resources/db/simulator).

## Core flows

### Catalog publication

Enable `MESSAGING_ENABLED` and configure the tokens in `.env.example`. Use the
[internal Catalog APIs](api.md#internal-catalog-apis) to publish and poll readiness.
Publication is explicit; demo events are not automatically published.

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

Matching version/hash readiness completes publication. In the M4 target, this
makes the occurrence eligible for reservations; there is no separate open-sales step.

Publishing freezes the occurrence and seats through database guards. It requires
a nonempty layout and future start. Only version 1 is supported; retries return
the saved publication. There is no editing, unpublish or version-advancement API,
so check terms first. Terms include SGD prices, a six-seat request maximum and
300-second hold cap. Snapshots are limited to 512,000 UTF-8 bytes.

Process health checks do not establish Kafka catch-up; inspect publication state
and backlog. Local Kafka has one broker, three fixed partitions per topic and
seven-day workflow retention; business facts target 30 days for Reporting.
Do not change partition counts without a controlled routing transition.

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

Inventory reserves all 1–6 seats or none. Its decision time sets the deadline to
five minutes or event start, whichever is earlier; retries never extend it. Live
reads remain advisory and return 503 when Inventory is unavailable. Checkout
progress remains readable from Booking.

### Checkout and finalization

Successful checkout:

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
    P->>K: PaymentSucceeded
    K->>B: Deliver financial success
    B->>K: FinalizeAllocation
    K->>I: Deliver finalization command
    I->>I: Lock and verify owner, hold, seats and deadline
    I->>I: Commit purchase allocation and accepted result
    I->>K: FinalizationAccepted
    K->>B: Deliver accepted result
    B->>B: Confirm booking
```

If payment succeeds but Inventory definitively rejects finalization, Booking saves
a command for [refund processing](#refund-processing). A missing finalization result
stays pending and is reconciled; it is not permission to refund.

An unresolved payment blocks a successor attempt. Only confirmed decline permits
another within the original deadline. Every command/result uses outboxes and receipts.

### Cancellation

Accepted cancellation:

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

The saved command starts [refund processing](#refund-processing). Rejected cancellation
leaves the booking `CONFIRMED`; an unknown result stays `CANCELLING`. Inventory decides
the cutoff under lock using database time: equality with event start is too late.

### Refund processing

Shared by failed checkout finalization and accepted cancellation:

```mermaid
sequenceDiagram
    participant B as Booking
    participant K as Kafka
    participant P as Payment
    participant S as Provider simulator
    B->>K: Request full refund (saved command)
    K->>P: Deliver refund command
    P->>P: Save refund against original financial identity
    P->>S: Refund or query status (HTTP, stable refund ID)
    S-->>P: Authoritative refund outcome
    P->>P: Commit refund outcome and result outbox
    P->>K: Refund result
    K->>B: Deliver refund result
    B->>B: Record refund progress
```

Refund acceptance is not completion. Unknown provider outcomes remain pending and
are reconciled using the same financial identities. Only a confirmed refund becomes
`REFUNDED`; refund delay never reverses an accepted cancellation.

## Kafka contracts

Implemented Catalog schemas and examples are in `contracts/v1/`. Snapshot hashes use SHA-256 over
canonical UTF-8 JSON: record field order, seats sorted by UUID text and UTC times
at PostgreSQL microsecond precision.

| Stream | Producer → consumer | Aggregate key |
| --- | --- | --- |
| Catalog publication / installation result | Booking ↔ Inventory | Occurrence ID |
| Hold commands / results | Booking ↔ Inventory | Hold ID |
| Purchase allocation commands / results | Booking ↔ Inventory | Checkout ID |
| Payment commands / results | Booking ↔ Payment | Checkout ID |
| Booking and financial facts | Booking / Payment → Reporting | Checkout ID |

Envelopes carry message/operation IDs, schema version, producer, aggregate sequence,
correlation/causation and source time. Commands bind the owner, purchase terms and
relevant hold/payment/allocation identities. Retries preserve identity and binding;
reuse with changed terms is a conflict. Reporting uses its own consumer group.

## Design patterns

### Transactional outbox and consumer idempotency

Each service commits business changes, receipts, stream position and outgoing
messages atomically as applicable. Consumers acknowledge offsets after commit.
Relays send outside database locks using 30-second leases and two-second retries.
Duplicates are expected: identical message identities/bytes are harmless; conflicting
bytes are quarantined. Per-aggregate source sequences and version/hash bindings fence
stale work. Sequence gaps retry without advancing offsets; there is no cross-topic ordering.

Malformed or unsupported messages enter `messaging.quarantine` with raw bytes,
source coordinates and a reason. A diagnostic outbox entry commits alongside them;
diagnostics omit raw payloads. Failed quarantine writes prevent acknowledgement.
Infrastructure failures retry. Quarantine neither rejects the business operation
nor advances its domain sequence. Receipts, bindings and quarantine are not automatically pruned.

### Saga recovery and projections

Booking persists saga progress and reconciles stalled operations using their
original IDs and bindings. Missing responses or NOT_FOUND observations do not
prove failure: a delayed command may still execute. The owner must return a durable
acceptance or definitive rejection before compensation. Stale results cannot
release replacement allocations or overwrite newer state.

Retries preserve financial identities; Payment alone reconciles provider uncertainty.
Exhausted recovery flags operator attention separately from business state. Accepted
cancellation remains final while its refund is pending. History preserves original
purchase seats/prices even after resale.

Reporting deduplicates booking, cancellation, capture and refund facts in its own
store. Replay never issues commands. Rebuilds beyond retained Kafka history require
consistent owner snapshots and publication watermarks with no event gap.

### Security boundaries

Local Kafka uses separate SASL/PLAIN identities, topic/group ACLs and loopback host
ports. Transport is unencrypted and unsuitable for Internet deployment. The
authenticated controller stays inside Docker; customer credentials never enter Kafka.

Service HTTP reads use scoped bearer credentials; customer APIs use sessions and
CSRF protection. Scan policy and runtime patch details live with the
[operating scripts](../scripts/README.md#security-and-runtime-images).

## API and local development

- [API reference](api.md): implemented customer, internal and provider endpoints.
- [Quick start](../README.md#quick-start): configuration, startup and demo credentials.
- [Operating scripts](../scripts/README.md): message repair, migration rehearsal and scans.

## Testing and CI

JUnit/Testcontainers exercises real PostgreSQL, Kafka and independent service
processes. [CI](../.github/workflows/ci.yml) runs Maven verification, container
smokes, Kafka ACL checks and dependency/image scans. The M4 acceptance suite must
cover duplicate/conflicting messages, allocation races, outages, lost outcomes,
replay and migration invariants; passing the present suite does not complete M4.
Run commands are in [verification](../README.md#verification).

## Future work

Complete M4 ownership/workflow cutover and Reporting first. Later stages add
observability, Redis and measured performance, cloud delivery, then Kubernetes/Helm,
Argo CD and multi-broker failure experiments. These are outside this M4 design.
