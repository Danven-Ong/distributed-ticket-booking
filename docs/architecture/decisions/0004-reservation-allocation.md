# 0004: PostgreSQL seat locks and durable hold identity

Status: accepted for the reservation increment.

## Context

Multiple application instances must atomically allocate bounded groups of assigned
seats. A lost HTTP response must not create a second intended hold, and delayed
release must not erase replacement ownership. Catalog owns occurrence/seat
definitions; booking owns the current pointer and hold history.

## Decision

Use one booking.seat_inventory row per catalog seat, keyed by occurrence and seat.
Its nullable hold_id references immutable hold_seat membership through a composite
foreign key, preventing pointers to another occurrence or an unheld seat. Hold rows
contain trusted owner, expiry, optional release instant and successful-request key.
The current pointer's primary key gives each seat one ownership slot.

Creation runs in one short READ COMMITTED transaction:

1. Validate/canonicalize the bounded request and check for an existing owner/key.
2. Read the occurrence, then insert a provisional hold with unique owner/key. A
   concurrent duplicate waits on that uniqueness check and replays after commit.
3. Initialize missing inventory rows from valid catalog seats in seat UUID order.
4. Lock requested inventory rows with ORDER BY seat_id FOR UPDATE. Verify all exist.
5. Sample database wall-clock time after waiting. Read referenced hold expiry in a
   **separate statement with a fresh snapshot**; reject active ownership or a started event.
6. Set the final deadline, insert immutable membership, replace the locked pointers,
   and commit. Any failure rolls back the provisional key and every inventory change.

The separate ownership read matters: a locking SELECT's original snapshot can
predate the competing transaction whose row lock it waited for. Locking inventory
and joining hold lifecycle in the same initial snapshot is insufficient. All
inventory pointers remain locked through the fresh read and final updates.

Release locks its owned hold, then its original seats in the same seat order.
It records release only if still active and clears pointers only matching its ID.
Allocation never locks/updates a previous hold row, avoiding a hold-versus-inventory
lock cycle with release. Concurrent release/reclaim can serialize in either order
without changing a newer pointer. Terminal status is derived, so no expiry worker
must run for correctness and there is no stored ACTIVE state requiring repair.

No external network calls occur in these transactions. No JVM-local lock or
shared-cache lock participates in correctness. Failures after an uncertain commit
are recovered by replaying the same owner/key.

## Alternatives

Conditional UPDATE predicates can also enforce allocation, but still acquire row
locks, and a partial multi-seat match must roll back. Explicit locking makes the
initial implementation and its lock order easier to inspect. Version-based
optimistic allocation could avoid early locking but introduces extra conflict
retries on hot inventory. Neither alternative is implemented merely for comparison;
the baseline must first demonstrate where an alternative would help.

## Consequences

Hot seats serialize at PostgreSQL. Sorting limits deadlock risk; bounded waits and
transaction rollback remain necessary. Distinct seats can progress independently.
Hold membership and keys remain durable after expiry/release; storage maintenance
is a future operational decision. There is no general transition-event framework,
availability cache, cleanup scheduler, speculative payment state or strategy layer.

PostgreSQL references: [row locks and deadlocks](https://www.postgresql.org/docs/18/explicit-locking.html),
[READ COMMITTED snapshots](https://www.postgresql.org/docs/18/transaction-iso.html),
[database time functions](https://www.postgresql.org/docs/18/functions-datetime.html).
