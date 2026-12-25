# System design

Customers choose specific seats for a performance. The system must never sell the same seat twice, and
every purchase must reach a clear result, even after crashes, retries and lost messages.

Services coordinate over Kafka. The only HTTP calls between services are Booking's live reads from
Inventory and Payment's calls to the provider. Endpoints are in the [API reference](api.md).

**Not covered:** real charges, card storage, notifications, partial cancellation, ticket transfer,
changing prices, editing a published event, or high availability.

**Contents:** [Architecture](#architecture) · [Data models](#data-models) ·
[Core flows](#core-flows) · [Kafka contracts](#kafka-contracts) ·
[Reliability patterns](#reliability-patterns) · [Observability](#observability) ·
[Testing](#testing)

**Terms used below**

| Term | Meaning |
| --- | --- |
| Outbox | A table where a service saves outgoing messages in the same transaction as its change; a relay then publishes them to Kafka |
| Receipt | A record that a message was applied, so a redelivered copy is skipped |
| Stream sequence | Each sender numbers its messages about one hold or checkout (1, 2, 3…), so the receiver applies them in order |
| Parked | A message that arrived before its predecessor, set aside so the rest of its partition keeps flowing |
| Quarantine | A stored copy of a message that could not be applied (malformed, unsupported or conflicting), kept for replay or resolution |
| Fact | The complete current state of a checkout or payment, published for Reporting |

## Architecture

![Architecture: services coordinate through Kafka, each with its own database; traces, logs and metrics flow to Grafana](architecture.svg)

| Component | Responsibility | Transport |
| --- | --- | --- |
| Nginx | Shares requests between the copies of Booking; skips one that is down | Customer HTTP |
| Booking | Customer APIs, Catalog/Auth, purchase terms, bookings and saga coordination | Customer HTTP; Kafka; authenticated Inventory reads |
| Redis | One-second cache of Inventory's seat availability, and rate-limit counts, shared by the copies of Booking; optional | Booking only |
| Inventory | Holds, expiry, allocation, finalization and release | Kafka; authenticated HTTP reads |
| Payment | Financial attempts, refunds and provider reconciliation | Kafka; provider HTTP; read-only diagnostic HTTP |
| Reporting | Independent booking and cash-flow projections; never authorizes work | Kafka facts; writes only quarantine diagnostics |
| Provider simulator | Idempotent simulated charges and refunds | Authenticated HTTP |

Each service owns its database. No service reads another's tables; IDs from another service are plain
references, not foreign keys.

**Two copies of Booking.** Either copy can serve any customer, because sessions are in the database.

- Each row of background work is locked by one copy at a time, and Kafka splits messages between them.
- Nginx never repeats a request that changes data once a copy may have received it. The customer retries
  with the same `Idempotency-Key`.
- If a copy is killed, the message it was sending goes out after 30 s, and the other copy takes over its
  share of Kafka within 45 s.

**Seat availability cache.** Both copies share each event's availability in Redis for up to one second.

- When it expires, simultaneous requests in one copy share a single read from Inventory.
- It is safe to be slightly old, because only Inventory's hold transaction gives out a seat.
- When Redis is down or slow, Booking reads Inventory directly.

**Rate limits.** New holds are limited per account and in total, and logins per username and address
([values](api.md#rate-limits)). Checkout, payment and cancellation are not limited: those customers already
hold seats, so refusing them would strand a purchase.

- Each limit is a token bucket in Redis, because a count kept in each copy would allow double. One Lua
  script checks and takes the tokens in a single step, so two copies cannot both take the last one.
- The limits protect speed, not correctness: PostgreSQL alone prevents double booking. So when Redis is
  down or slower than half a second, requests go ahead uncounted rather than all being refused.
- Not covered: guessing many usernames from one address.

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
    direction LR
    CATALOG ||--o{ HOLD : ""
    CATALOG ||--o{ ALLOCATION : ""
    HOLD ||--|{ HOLD_SEAT : ""
    HOLD_SEAT ||--o| PURCHASE_SEAT : ""
    ALLOCATION o|--o| HOLD_SEAT : ""
    ALLOCATION o|--o| PURCHASE_SEAT : ""
    CATALOG {
        uuid occurrence_id PK
    }
    HOLD {
        uuid id PK
        uuid occurrence_id FK
        timestamptz expires_at
    }
    HOLD_SEAT {
        uuid hold_id PK,FK
        uuid occurrence_id PK,FK
        uuid seat_id PK
    }
    PURCHASE_SEAT {
        uuid booking_id PK,FK
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
    }
    ALLOCATION {
        uuid occurrence_id PK,FK
        uuid seat_id PK,FK
        uuid hold_id FK
        uuid booking_id FK
    }
```

### Payment

At most one unresolved attempt per client/checkout; refund status lives on the attempt.
The provider simulator keeps its own payment ledger.

```mermaid
erDiagram
    direction LR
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

| Table | Key | What it holds |
| --- | --- | --- |
| `checkout_projection` | `checkout_id` | The event and how the checkout ended |
| `payment_projection` | `payment_id` | Its checkout, and the amounts captured and refunded |
| `source_status` | `source` | When each source was last applied and last processed |

## Core flows

Every Kafka message is saved in the sender's outbox first. Holds, checkouts and cancellations carry an
`Idempotency-Key`, and payments and refunds keep one ID, so a retry never repeats the work.

### Catalog publication

```mermaid
sequenceDiagram
    title Dotted arrows: Kafka messages. Solid arrows: HTTP calls.
    actor O as Operator
    participant B as Booking
    participant I as Inventory
    O->>B: Publish the event
    Note over B: Freeze seats and prices
    B->>O: 202 with a status URL
    B--)I: CatalogPublished
    Note over I: Install the catalog
    I--)B: CatalogInstallationResult
    Note over B: Check version and hash match
    O->>B: Check status
    B->>O: PUBLISHING, INVENTORY_READY or REJECTED
```

Publishing is explicit and freezes the occurrence and seats; there is no edit or
unpublish. A matching installed version/hash makes the occurrence eligible for holds.

### Holds and live reads

```mermaid
sequenceDiagram
    title Dotted arrows: Kafka messages. Solid arrows: HTTP calls.
    actor C as Customer
    participant B as Booking
    participant I as Inventory
    C->>B: Hold these seats
    Note over B: Save the request
    B->>C: Accepted, seats not held yet
    B--)I: CreateHold
    Note over I: Lock the seats, check them,<br/>then hold all or none
    I--)B: HoldAccepted or HoldRejected
    C->>B: Read the hold or seat availability
    B->>I: Live read
    I->>B: Current state and time
    B->>C: What Inventory reported
```

Inventory reserves all 1–6 seats or none. It rejects a request older than 28 seconds (30 s less 2 s for
clock differences) as `COMMAND_TOO_OLD`. A hold lasts up to five minutes, never past the event start, and
retrying does not extend it. Live reads return 503 while Inventory is down.

### Checkout and finalization

The payment request and its `RequestPayment` commit together. Acceptance saves work;
capture arrives as a versioned `PaymentStateChanged`. Booking ignores versions it has
already applied, so delayed or duplicate results cannot move a checkout backwards.

```mermaid
sequenceDiagram
    title Dotted arrows: Kafka messages. Solid arrows: HTTP calls.
    actor C as Customer
    participant B as Booking
    participant I as Inventory
    participant P as Payment
    participant S as Provider
    C->>B: Check out this hold
    B->>I: Read the hold
    Note over B: Save the price and<br/>payment request
    B->>C: 201, payment pending
    B--)P: RequestPayment
    Note over P: Save the attempt
    P--)B: PaymentAccepted
    P->>S: Charge, or ask for the result
    P--)B: PaymentStateChanged (SUCCEEDED)
    B--)I: FinalizeAllocation
    Note over I: Check the hold and deadline,<br/>then sell the seats
    I--)B: FinalizationAccepted
    Note over B: Confirm the booking
    C->>B: Check status
    B->>C: CONFIRMED with booking ID
```

A definitive finalization rejection after payment starts a [refund](#cancellation-and-refunds); a
missing result stays pending and is reconciled. Only a confirmed decline permits
another payment attempt within the original deadline.

Payment saves each charge or refund first, then five workers settle them with the provider. Each worker
reserves one payment for 5 seconds. If it crashes or is slow, another worker takes over with the same
payment ID, so the customer is charged only once.

### Cancellation and refunds

```mermaid
sequenceDiagram
    title Dotted arrows: Kafka messages. Solid arrows: HTTP calls.
    actor C as Customer
    participant B as Booking
    participant I as Inventory
    participant P as Payment
    participant S as Provider
    C->>B: Cancel this booking
    B->>C: 202 CANCELLING
    B--)I: CancelAllocation
    Note over I: Check the cutoff,<br/>then release the seats
    I--)B: CancellationAccepted
    Note over B: Save CANCELLED and<br/>the refund request
    B--)P: RequestRefund
    Note over P: Save the refund
    P->>S: Refund, or ask for the result
    P--)B: PaymentStateChanged (REFUNDED)
    C->>B: Check status
    B->>C: CANCELLED, refund REFUNDED
```

- Inventory checks the event cutoff under lock, using database time. A rejection leaves
  the booking `CONFIRMED`; an unknown result stays `CANCELLING`.
- The same refund path compensates a checkout whose payment was captured too late or whose
  finalization was rejected.
- An owed refund is never refused for the hold deadline, unknown provider outcomes are
  reconciled with the same IDs, and a slow refund never reverses an accepted cancellation.

### Checkout lifecycle

Checkout and cancellation are sagas coordinated by Booking; a refund is the compensation. It is always a
full refund, whether the customer never got the seats (`REFUNDED`) or gave them up (`CANCELLED`).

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

When a step gets stuck, Booking asks again with the same ID:

- It asks up to 24 times, then marks the step `ACTION_REQUIRED` for a person.
- No answer never counts as a failure, so nothing is refunded or released without a definite one.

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

**Commands**
- Each binds its owner, terms and related identities; reusing an identity with changed
  terms is a conflict.
- Every outcome is stored, including definitive rejections, so a retry gets the same answer.
- A checkout's Payment and Inventory commands use separate sequences.
- Payment emits one `PaymentStateChanged` per stored version change. A status query is
  read-only, and absent work is `UNKNOWN`, never a rejection.

**Facts**
- Each carries the complete current state and a version. Reporting keeps the newest version and ignores
  older ones and duplicates, so it never has to wait for a missing one.
- Kafka keeps every version, so Reporting can be rebuilt from the full history.

**Reporting** applies each fact with an upsert that only moves to a newer version, and
computes reports at read time in one snapshot, so several payment attempts never multiply
a booking. A source is STALE when its consumer lags for over 30 s. The
[offline rebuild](../scripts/README.md#reporting-rebuild) resets the group before
truncating, so an interrupted rebuild replays harmlessly.

## Reliability patterns

```mermaid
flowchart TB
    T["Change and outbox row<br/>saved in one transaction"] --> K["Relay sends<br/>it to Kafka"] --> C{"Check the<br/>message"}
    C -->|Next in order| A["Apply once, then<br/>commit the offset"]
    C -->|Already applied| D["Skip the duplicate"]
    C -->|Invalid or conflicting| Q["Quarantine, then<br/>replay or resolve"]
    C -->|Earlier one missing| G["Retry for 30 s,<br/>then park"]
    G -->|It arrives| A
    G -->|It is lost| L["Resend from outbox<br/>or mark as lost"]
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

**Lost messages.** If Kafka deleted a message before it was read, an operator resends it from the sender's
outbox. If that copy is gone too, they can mark it lost, but only after strict checks
([message repair](../scripts/README.md#message-repair)). If it turns up later, it is quarantined, not applied.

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

**Security.** Each service logs in to Kafka with its own password (SASL) and may use only its own
topics and groups (ACLs). The traffic is not encrypted, so Kafka's ports are open only to the same
machine; running across machines would need TLS. Service HTTP reads use scoped
bearer tokens; customer APIs use sessions and CSRF protection.

## Observability

Booking, Inventory, Payment and Reporting record OpenTelemetry traces: one span per HTTP request, SQL
statement, outgoing HTTP call, Kafka publish and Kafka delivery.

**Across Kafka, traces are linked, not continued.** A message can wait in an outbox, in
Kafka or in a retry for minutes; one trace spanning all of it would be unreadable. So each
hop starts a new trace that **links** to the span that caused it, and the waiting time is
recorded on the span instead (`messaging.outbox.wait_ms` and `messaging.kafka.delay_ms`).

```mermaid
flowchart LR
    A["<b>Trace A: Booking</b><br/>Saves the change<br/>and an outbox row"]
    B["<b>Trace B: relay</b><br/>Publishes to Kafka,<br/>records outbox wait"]
    C["<b>Trace C: Inventory</b><br/>Applies the message,<br/>records Kafka delay"]
    A -->|outbox row| B
    B -->|Kafka header| C
    B -.->|links to| A
    C -.->|links to| B
```

- **Stored context:** outbox, quarantine and parked rows keep the trace context (`traceparent`) of the
  span that wrote them, so a message sent or replayed later still links back.
- **A missing or malformed header** starts an unlinked trace and never blocks processing.
- **Direct HTTP calls** (Booking to Inventory, Payment to the provider) stay in one trace.
- **Business IDs** such as checkout, hold and booking are on the spans, so a trace can be found from a
  checkout ID. They are never metric labels.
- **Workers** record a span only for a run that found work or failed.

**Before a span leaves the service**, it passes two filters:

```mermaid
flowchart LR
    O["One recorded step,<br/>such as a request<br/>or database query"] --> N
    subgraph F["Two filters"]
        N["<b>1. Noise filter</b><br/>Drops steps that are<br/>not part of real work,<br/>such as idle checks"] --> P["<b>2. Privacy filter</b><br/>Removes error messages,<br/>URLs, SQL values<br/>and user details"]
    end
    P --> E["Sent to<br/>Grafana"]
```

**Logs.** In containers each service logs one JSON object per line with its trace ID and the request or
message IDs, so a trace leads to its log lines.

**Stack.** The Compose `observability` profile runs it; `OTEL_EXPORT_ENABLED=true` turns on export.

- **Traces** go to an OpenTelemetry Collector, which removes private data again, then to Tempo.
- **Logs** are read from Docker's log files by the Collector and sent to Loki.
- **Metrics** are scraped by Prometheus from a management port (9464) that Compose never publishes.
- **Grafana**, open only to the same machine, shows all three, with links from a trace to its logs.

In Grafana, under Explore → Tempo, `{ span.checkout.id = "<id>" }` finds a checkout's request and
`{ span.aggregate.id = "<id>" }` finds every Kafka hop it caused.

## Testing

JUnit and Testcontainers run real PostgreSQL, Kafka and service processes, covering races, duplicates,
outages, restarts and migrations. [CI](../.github/workflows/ci.yml) adds the fast system tests, container
smokes, Kafka ACL checks and scans. See [how to run them](../README.md#tests).

**System tests.** [`system-tests`](../system-tests) treats the services as black boxes: it starts the five
built jars against real PostgreSQL and Kafka, drives them over HTTP and checks each service's own
database. The fast suite (`-Psystem-tests`, about 5 minutes) covers crashes at four messaging points,
quarantine replay, lost messages and a Reporting outage.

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

In outages longer than 28 s, holds requested early are rejected for being too old (35 in A2). These numbers
are from before the relay was made faster ([performance](PERFORMANCE.md)).

**Tracing tests** check that traces
[link up across Kafka](../libs/kafka-messaging/src/test/java/com/danven/messaging/MessageTracingIT.java),
[cover every request](../services/booking/src/test/java/com/danven/ticketbooking/TracingCoverageIT.java) and
[leave out private data](../libs/kafka-messaging/src/test/java/com/danven/messaging/telemetry/TelemetryFiltersTest.java).
Each check was also run with its rule removed, to confirm it fails.
