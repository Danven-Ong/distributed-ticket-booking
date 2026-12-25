# System design

Customers choose specific seats for a performance. Competing requests must never
sell the same seat twice, and purchases must complete or recover across crashes,
retries and lost messages without losing financial identities.

Services coordinate over Kafka. The only service-to-service HTTP calls are Booking's live
reads from Inventory and Payment's provider calls. Endpoints are in the [API reference](api.md).

Non-goals: real charges, card storage or notifications; partial cancellation,
transfer or dynamic pricing; editing published Catalog data; production HA on the
local single-broker stack.

**Contents:** [Architecture](#architecture) · [Data models](#data-models) ·
[Core flows](#core-flows) · [Kafka contracts](#kafka-contracts) ·
[Reliability patterns](#reliability-patterns) · [Observability](#observability) ·
[Testing](#testing)

**Terms used below**

| Term | Meaning |
| --- | --- |
| Outbox | A table where a service saves outgoing messages in the same transaction as its change; a relay then publishes them to Kafka |
| Receipt | A record that a message was applied, so a redelivered copy is skipped |
| Stream sequence | A per-producer, per-aggregate counter; consumers apply that stream's messages in order |
| Parked | A message that arrived before its predecessor, set aside so the rest of its partition keeps flowing |
| Quarantine | A stored copy of a message that could not be applied (malformed, unsupported or conflicting), kept for replay or resolution |
| Fact | The complete current state of a checkout or payment, published for Reporting |
| Binding | The identities and terms a command commits to (owner, seats, prices, Catalog version); reusing them with changes is a conflict |

## Architecture

```mermaid
flowchart LR
    C[Customer] -->|HTTP| N[Nginx load balancer]
    subgraph B[Booking saga coordinator]
        B1[Booking 1]
        B2[Booking 2]
    end
    N --> B1
    N --> B2
    B -->|Seat availability, rate limits| RC[(Redis)]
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
| Nginx | Shares requests between the copies of Booking; skips one that is down | Customer HTTP |
| Booking | Customer APIs, Catalog/Auth, purchase terms, bookings and saga coordination | Customer HTTP; Kafka; authenticated Inventory reads |
| Redis | One-second cache of Inventory's seat availability, and rate-limit counts, shared by the copies of Booking; optional | Booking only |
| Inventory | Holds, expiry, allocation, finalization and release | Kafka; authenticated HTTP reads |
| Payment | Financial attempts, refunds and provider reconciliation | Kafka; provider HTTP; read-only diagnostic HTTP |
| Reporting | Independent booking and cash-flow projections; never authorizes work | Kafka facts; writes only quarantine diagnostics |
| Provider simulator | Idempotent simulated charges and refunds | Authenticated HTTP |

Each process owns its database and migrations. There is no cross-service SQL or
shared persistence model; cross-service IDs are references, not foreign keys.

**Two copies of Booking.** Either copy can serve any customer, because sessions are in the
database. Both run the same relays and workers: each row of work is locked and leased by one
copy, and Kafka splits the partitions between them. Nginx never repeats a request that changes
data once a copy may have received it; the customer retries with the same `Idempotency-Key`.
A killed copy's leased message is sent after 30 s and its partitions move within 45 s.

**Seat availability cache.** Booking keeps each event's availability in Redis for up to one second,
shared by both copies. When it expires, simultaneous requests in one copy share a single read from
Inventory. Failures are never saved, and an answer that took part of the second is kept only for the
rest of it. It is safe to be slightly old because only Inventory's hold transaction allocates a seat.
Redis stores nothing on disk, and when it is down or slow, Booking reads Inventory directly.

**Rate limits.** New holds are limited per account and in total, and logins per username and address
([values](api.md#rate-limits)). Checkout, payment and cancellation are not: those customers already hold
seats, so refusing them would strand a purchase.

- Each limit is a token bucket in Redis, because a count kept in each copy of Booking would allow double.
  One Lua script checks and takes the tokens in a single step, so two copies cannot both take the last
  one, and a refused request uses up neither hold limit.
- The limits protect speed, not correctness: PostgreSQL alone prevents double booking. So when Redis is
  down or slower than half a second, requests go ahead uncounted and Redis is left alone for a second.
  Refusing everyone would turn a Redis failure into an outage. The cost is no protection until Redis is
  back.
- `booking_rate_limit_requests_total` counts requests that were allowed, refused by either limit, or
  unchecked.
- Not covered: guessing many usernames from one address. A refused hold still reads the session from the
  database.

## Data models

Essential columns only (`PK` primary key, `FK` local foreign key, `UK` unique key).
Exact SQL: [Booking](../services/booking/src/main/resources/db/migration),
[Inventory](../services/inventory/src/main/resources/db/migration),
[Payment](../services/payment/src/main/resources/db/migration),
[Reporting](../services/reporting/src/main/resources/db/migration),
[provider](../services/payment-simulator/src/main/resources/db/simulator).

### Booking

`hold_id` and `payment_id` reference Inventory and Payment. Purchase membership
is history, not current seat ownership. `payment_request` and `inventory_operation` hold
the saga state: phase, last observed result and whether a person must act.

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
    CHECKOUT ||--o{ PAYMENT_REQUEST : ""
    CHECKOUT ||--o{ INVENTORY_OPERATION : ""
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
    PAYMENT_REQUEST {
        uuid id PK
        uuid checkout_id FK
        uuid payment_id UK
        varchar phase
        varchar observed_status
        bigint observed_version
        boolean action_required
    }
    INVENTORY_OPERATION {
        uuid id PK
        uuid checkout_id
        uuid booking_id
        text kind
        text outcome
    }
```

### Inventory

One allocation row per occurrence/seat points to its current hold or purchase
(nullable, mutually exclusive). Historical membership survives release and resale.
`operation` stores each decided command's result, so a retried command gets the same answer.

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

Inventory reserves all 1–6 seats or none. Commands older than 28 seconds (30 s less
2 s for clock skew) are rejected as `COMMAND_TOO_OLD`. The deadline is set once, at min(decision + 300 s, request + 298 s, event
start), and retries never extend it. Live reads return 503 while Inventory is down.

### Checkout and finalization

The payment request and its `RequestPayment` commit together. Acceptance saves work;
capture arrives as a versioned `PaymentStateChanged`. Booking ignores versions it has
already applied, so delayed or duplicate results cannot move a checkout backwards.

```mermaid
sequenceDiagram
    actor Customer
    participant B as Booking
    participant K as Kafka
    participant P as Payment
    participant S as Provider simulator
    participant I as Inventory
    Customer->>B: Check out hold (HTTP, idempotency key)
    B->>I: Read owned hold and Catalog binding (HTTP)
    I-->>B: Authoritative hold observation
    B->>B: Save purchase terms and payment command
    B-->>Customer: 201 checkout, payment pending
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
    Customer->>B: Poll checkout (HTTP)
    B-->>Customer: CONFIRMED with booking ID
```

A definitive finalization rejection after payment starts a [refund](#cancellation-and-refunds); a
missing result stays pending and is reconciled. Only a confirmed decline permits
another payment attempt within the original deadline.

Payment saves each charge or refund first, then a fixed number of workers (`PAYMENT_WORKERS`,
default 5) settle them with the provider, one each at a time. A worker leases a payment for
5 seconds, holds no database connection during the provider call, and rests only when nothing
is due or after an error. If a lease runs out because a worker crashed or was slow, another
worker asks again with the same payment ID, so the provider charges once.

### Cancellation and refunds

```mermaid
sequenceDiagram
    actor Customer
    participant B as Booking
    participant K as Kafka
    participant I as Inventory
    participant P as Payment
    participant S as Provider simulator
    Customer->>B: Cancel booking (HTTP, idempotency key)
    B->>B: Save CANCELLING and cancellation command
    B-->>Customer: 202 CANCELLING
    B->>K: CancelAllocation
    K->>I: Deliver cancellation command
    I->>I: Lock allocation, check event cutoff, release seats
    I->>K: CancellationAccepted
    K->>B: Deliver accepted result
    B->>B: Commit CANCELLED and refund command
    B->>K: RequestRefund (stable refund ID)
    K->>P: Deliver refund command
    P->>P: Save refund against the original payment
    P->>S: Refund or query status (HTTP, stable refund ID)
    S-->>P: Authoritative refund outcome
    P->>K: PaymentStateChanged (REFUNDED)
    K->>B: Deliver refund result
    Customer->>B: Poll booking (HTTP)
    B-->>Customer: CANCELLED, refund REFUNDED
```

- Inventory checks the event cutoff under lock, using database time. A rejection leaves
  the booking `CONFIRMED`; an unknown result stays `CANCELLING`.
- The same refund path compensates a checkout whose payment was captured too late or whose
  finalization was rejected.
- An owed refund is never refused for the hold deadline, unknown provider outcomes are
  reconciled with the same IDs, and a slow refund never reverses an accepted cancellation.

### Checkout lifecycle

Checkout and cancellation are sagas coordinated by Booking; a refund is the compensation.

```mermaid
stateDiagram-v2
    [*] --> PAYMENT_PENDING
    PAYMENT_PENDING --> DECLINED: payment declined
    DECLINED --> PAYMENT_PENDING: retry before the deadline
    PAYMENT_PENDING --> EXPIRED: deadline passed, nothing charged
    PAYMENT_PENDING --> FINALIZATION_PENDING: payment succeeded
    PAYMENT_PENDING --> REFUND_PENDING: captured after the deadline
    FINALIZATION_PENDING --> CONFIRMED: Inventory finalized
    FINALIZATION_PENDING --> REFUND_PENDING: finalization rejected
    REFUND_PENDING --> REFUNDED
    CONFIRMED --> CANCELLING: customer cancels
    CANCELLING --> CONFIRMED: past the cutoff
    CANCELLING --> CANCELLED: seats released, refund requested
```

Stalled steps are reconciled with their original IDs:
- Up to 24 status queries, then `ACTION_REQUIRED`.
- Silence or NOT_FOUND never proves failure, so nothing is compensated without a
  definitive answer.
- If Booking only gave up waiting, a later authoritative answer resumes the checkout; an
  inconsistency waits for a person.
- Stale results never release a replacement allocation.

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

Local Kafka has one broker and three partitions per topic.

**Envelope.** Every message carries message and operation IDs, schema version, producer,
aggregate sequence, correlation and causation IDs, and source time.

**Commands**
- Each binds its owner, terms and related identities; reusing an identity with changed
  terms is a conflict.
- Every outcome is stored, including definitive rejections, so a retry gets the same answer.
- A checkout's Payment and Inventory commands use separate sequences.
- Payment emits one `PaymentStateChanged` per stored version change. A status query is
  read-only, and absent work is `UNKNOWN`, never a rejection.

**Facts**
- Each carries complete current state and is staged in the same transaction as the change.
- Its sequence is a per-key version: consumers keep the highest, ignore duplicates and
  older versions, quarantine different content at the same version, and never wait for gaps.
- Fact topics keep every version, so a rebuild replays full history.
- The relay sends workflow messages before facts, and no service coordinates from facts.

**Reporting** applies each fact with an upsert that only moves to a newer version, and
computes reports at read time in one snapshot, so several payment attempts never multiply
a booking. A source is STALE when its consumer lags for over 30 s. The
[offline rebuild](../scripts/README.md#reporting-rebuild) resets the group before
truncating, so an interrupted rebuild replays harmlessly.

## Reliability patterns

```mermaid
flowchart LR
    T["Business change + outbox row<br/>(one transaction)"] --> RL[Relay] --> K[Kafka]
    K --> V{Valid?}
    V -- no --> Q["Quarantine<br/>replay or resolve"]
    V -- yes --> S{Stream sequence}
    S -- next --> A["Effect + receipt + position<br/>(one transaction), then commit offset"]
    S -- already applied --> D["Skip duplicate;<br/>a conflict is quarantined"]
    S -- gap --> G["Retry 30 s, then park;<br/>partition moves on"]
    G -- predecessor applied --> A
    G -- predecessor lost --> L["Resend from outbox,<br/>or acknowledge lost"]
```

**Outbox and receipts.** Each service commits business changes, receipts and outgoing
messages in one transaction; the Kafka offset is committed only after it. A failure
retries only its partition, never skipping. The shared
[`libs/kafka-messaging`](../libs/kafka-messaging) library provides the outbox, relay,
receipts and quarantine; each service owns its own `messaging` tables, contracts and
handlers. The relay rests only when nothing is waiting. In Booking it has its own two database
connections (`messaging.relay-connections`), so a crowd of waiting customers cannot hold it back.

**Quarantine.** Malformed, unsupported or conflicting messages are stored with raw bytes
and key. An operator replays them through the live path, even after Kafka deleted the
original, or resolves them ([message repair](../scripts/README.md#message-repair)).

**Parking.** Workflow messages apply strictly in sequence per stream (one producer, one
aggregate). A message whose predecessor is missing parks after 30 seconds, so unrelated
aggregates on its partition keep flowing; parked messages apply in order once the gap
fills. No sequence is skipped.

**Lost sequences.** If Kafka deleted a message unread, the operator resends it from the
producer's outbox. Only when it is gone everywhere may they acknowledge it lost, and the
consumer accepts that only if all of these hold:
- the stream is exactly one message short;
- a later message is parked;
- the gap is over 15 minutes old;
- no quarantined row could be the missing message.

A late copy of an acknowledged sequence is quarantined.

**Start positions.** Consumers never choose where to start (`auto.offset.reset=none`).
- A new partition starts at the log start.
- A partition whose position is lost, or whose unread records were deleted, is paused,
  logged and reported DOWN while the others keep flowing, until an operator acknowledges
  the loss with [`messaging-offsets.ps1`](../scripts/README.md#consumer-positions).

**Retention.** Maintenance deletes expired messaging history in bounded batches:

| Data | Kept | Why |
| --- | --- | --- |
| Published outbox rows | 21 days | Outlive Kafka (about 14 days) so a lost record can be resent |
| Receipts | 15 days | Kafka can redeliver for about 14 days |
| Stream positions, sequences, operations | Forever | Stop old messages reapplying; financial audit |
| Fact topics | Forever | A rebuild replays full history |
| Resolved quarantine and parked rows | 30 days (Reporting quarantine: forever) | Unresolved rows are never deleted |
| Lost-sequence requests | Forever | Audit of each acknowledged loss |
| Consumer offsets (broker) | 30 days idle | Longer than any record lives |

An old sequence whose receipt has expired is skipped and counted instead of quarantined,
so a late re-send never reapplies.

**Security.** Kafka uses per-service SASL identities and topic/group ACLs on loopback
ports, unencrypted and unsuitable for Internet use. Service HTTP reads use scoped
bearer tokens; customer APIs use sessions and CSRF protection.

## Observability

Booking, Inventory, Payment and Reporting record OpenTelemetry traces through Micrometer: one span per HTTP request,
SQL statement, outgoing HTTP call, Kafka publish and Kafka delivery. A W3C `traceparent`
carries the context between processes.

**Across Kafka, traces are linked, not continued.** A message can wait in an outbox, in
Kafka or in a retry for minutes; one trace spanning all of it would be unreadable. So each
hop starts a new trace that **links** to the span that caused it, and the waiting time is
recorded on the span instead.

```mermaid
flowchart TB
    subgraph A["Trace A: Booking request"]
        R["POST /checkouts<br/>checkout.id, hold.id"] --> W["SQL: business change +<br/>outbox row, trace_parent = A"]
    end
    subgraph B["Trace B: relay worker run"]
        PB["&lt;topic&gt; publish<br/>messaging.outbox.wait_ms"]
    end
    subgraph C["Trace C: Inventory delivery"]
        PC["&lt;topic&gt; process<br/>messaging.kafka.delay_ms,<br/>envelope IDs"] --> W2["SQL: effect + its own<br/>outbox row, trace_parent = C"]
    end
    W -. "row stores A's span" .-> PB
    PB -- "Kafka header traceparent = B" --> PC
    PB -. link .-> R
    PC -. link .-> PB
```

- **Outbox rows** (and quarantine and parked rows) store the `traceparent` of the span
  that wrote them. The relay publishes in a span linked to it and sends its own context
  as the Kafka header. Rows written before tracing existed simply have no link.
- **Consumers, quarantine replay and parked drain** each start a new trace linked to the
  stored or received context. A missing or malformed header starts an unlinked trace and
  never blocks processing.
- **Direct HTTP calls** (Booking to Inventory, Payment to the provider) stay in one trace:
  the instrumented client sends `traceparent`, and the callee's span is a child.
- **Business IDs** (checkout, hold, booking, aggregate, operation, correlation and
  causation) are span attributes, so a trace can be found from a checkout ID. They are
  never metric labels, and trace IDs never replace business IDs.
- **Workers** record a span (`worker <Name>`) only for a run that found work or failed,
  so idle polls every few hundred milliseconds produce nothing.

**Before a span leaves the process** it passes two filters in the shared library:

```mermaid
flowchart LR
    O["Observation<br/>(HTTP, SQL, Kafka, worker)"] --> N{"Noise filter"}
    N -- "scheduler tick, Spring Security internals,<br/>SQL outside any work" --> X["Not recorded"]
    N -- kept --> S["Span"] --> P["Privacy filter"]
    P --> E["Exporter (OTLP)"]
    P -. "removes" .-> D["exception messages and stack traces,<br/>error descriptions, raw URLs and query strings,<br/>SQL bound values, user attributes"]
```

The error *type* is kept (for example `TimeoutException`); its message is not, because
driver and provider messages can contain data. Baggage is disabled, and `traceparent` is
the only tracing header on Kafka records.

**Logs.** In containers each service logs one ECS JSON object per line with `traceId`,
`spanId` and the request or message IDs from the logging context, so a trace leads to its
log lines. Local runs keep plain text.

**Stack.** The Compose `observability` profile runs it. With `OTEL_EXPORT_ENABLED=true`,
services send traces over OTLP to an OpenTelemetry Collector, which strips exception text
and raw URLs again and forwards them to Tempo; it also reads the services' JSON log lines
from Docker's log files into Loki. Prometheus scrapes each service's metrics from a
management port (9464) that Compose never publishes. Grafana, bound to localhost, has
Tempo, Loki and Prometheus as data sources, with trace-to-log links and an overview
dashboard. Export is off by default; spans, propagation and stored context still work
without it.

## Testing

JUnit/Testcontainers runs real PostgreSQL, Kafka and independent service processes,
covering races, duplicates, outages, restarts and migrations.
[CI](../.github/workflows/ci.yml) adds the fast system tests, container smokes, Kafka ACL
checks and dependency/image scans. See [tests](../README.md#tests).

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

| Scenario | Target | Result (worst of three) |
| --- | --- | --- |
| A1 Crash at each of 4 messaging points, for holds and payments | Converges, no duplicates | All 8 converged within 2.6 s of restart |
| A2 Kafka paused 60 s at 1 checkout/s | Drains within 30 s; admitted checkouts finish within 120 s | Drained 25.1 s after unpause; all 45 admitted checkouts confirmed by 24.0 s |
| A3a Payment stopped 60 s, 10 checkouts in flight | Pending, no refunds; finish within 60 s of restart | No refunds; all confirmed 6.6 s after restart |
| A3b Inventory stopped 60 s, holds and 5 finalizations in flight | Expired holds rejected; finalizations complete | Finalizations confirmed 3.0 s after restart |
| A3c Reporting stopped during 30 checkouts | Checkouts unaffected; caught up within 30 s | Checkouts p95 2.5 s; caught up 1.2 s after restart |
| A4 120 checkouts in 20 s, 20 cancelled | All finish within 120 s of the last | All finished by 55.0 s (p50 43.2 s, p95 52.8 s) |
| A5 Quarantined command with parked successors (fast suite) | Other traffic flows; replay drains in order | Unrelated checkout applied in 29 ms; drained in order |
| A6 Reporting after A4, then offline rebuild | Equals Booking and Payment before and after | Exact; FRESH 5.0 s after the rebuild |
| A7 Records deleted unread (fast suite) | Partition refused, others flow; lost stream settled | As targeted: CONFIRMED, one charge |

No run found a duplicate allocation, charge, refund or receipt.

- **A1:** a relay crash puts the message on Kafka twice (resent after its 30 s lease); it is applied once.
- **A2:** 35 holds requested early in the outage were rejected `COMMAND_TOO_OLD`.
- **A3b:** finalizations waited in `FINALIZATION_PENDING`; holds requested early were rejected, later ones were allocated on fresh time.
- **A4:** 3 checkouts were already reconciling. Booking's outbox peaked at 352 rows (oldest 50.2 s) and drained 0.6 s after the burst.
- **A5:** the target for unrelated traffic was the 30 s grace plus 10 s.
- **A6:** 103 confirmed, 20 cancelled, and captured and refunded amounts all match.
- **A7:** two variants. Kafka lost two results of one checkout; resending them from Payment's outbox or, once the outbox was cleaned, acknowledging each one lost drained the parked results. The partition reported health DOWN until reset.

**Tracing tests.** Run against a real OpenTelemetry SDK, PostgreSQL and the services'
own wiring; each check was also run with its rule removed, to confirm it fails.

| Test | Proves |
| --- | --- |
| [`MessageTracingIT`](../libs/kafka-messaging/src/test/java/com/danven/messaging/MessageTracingIT.java) | Outbox, quarantine and parked rows store the writer's context; the relay's header is its publish span, linked to the staging span; consumer, replay and drain traces link back; missing or malformed headers still process; idle worker runs record nothing; failures keep their type but lose their message; envelope IDs land on the consumer span |
| [`TracingCoverageIT`](../services/booking/src/test/java/com/danven/ticketbooking/TracingCoverageIT.java) (Booking) | One server span per request with its SQL inside; one client span per instrumented HTTP call, context propagated; no Spring Security or idle-poll spans; no raw URLs; a worker run holds the SQL after it begins; no exporter unless configured |
| [`TelemetryFiltersTest`](../libs/kafka-messaging/src/test/java/com/danven/messaging/telemetry/TelemetryFiltersTest.java) | The noise filter's rules, including SQL under a dropped scheduler tick; the privacy filter removes messages, URLs, bound values and error descriptions and keeps the error type |
| `InventoryServiceClientTest`, `ProviderClientTest` | Closing an instrumented HTTP client closes the real JDK client underneath |

Because of the 28-second hold limit, outages longer than that reject the holds requested
early in them rather than allocate late. In the burst drill Booking's relay published 14–17
records/s and its outbox held the longest message backlog. The relay has since been made faster
([performance](PERFORMANCE.md)); the drill numbers above are from before that.
