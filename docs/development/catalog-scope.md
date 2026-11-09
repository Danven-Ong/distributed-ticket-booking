# Catalog increment

## Objective

Read real event occurrences and their seat definitions through a small HTTP API.
This is an independent read-only slice while reservation/payment M0 rules remain
under review. It does not complete M0, M1 or implement live availability.

## Choices and affected files

V2 adds catalog.event_occurrence and catalog.seat, keyed by performance and seat.
Seat labels are unique within one performance, not globally. Use TIMESTAMPTZ for
the performance instant and integer minor currency units for prices; initial
currency is SGD. Catalog owns definitions; booking will own live allocation.

Controller and repository use explicit, parameterized JDBC SQL. There is no
service layer until orchestration/business logic requires one. Reads use normal
SELECTs without FOR UPDATE. Event listing has bounded limit/offset and stable
ordering; seat ordering is lexicographic by label. Search and advanced pagination
are later features. The supported demo has six seats, not a large venue layout.

The demo profile adds a repeatable Flyway seed separate from schema migrations.
It inserts one fixed synthetic event and six seats without overwriting data.
Compose opts into demo explicitly. The default profile has no seeded data.

## Acceptance checks

- HTTP reads return PostgreSQL data, including stable IDs, UTC timestamp, SGD
  currency and seat prices in cents.
- Unknown events return 404; malformed IDs and invalid pagination return 400.
- Existing events with no seats return an empty list, not 404.
- Database constraints reject duplicate labels per occurrence, orphan seats and
  negative prices; the same label is allowed for a different occurrence.
- Migrations run on a fresh database and the previous V1 database upgrades.
- Unit/integration verification and container smoke checks pass.

No reservation/payment schema, audit log, availability guarantees, admin writes,
identity, frontend, Kafka or cloud resources are included. Booking transitions
will be recorded alongside their workflows; catalog records are not an audit log.
