# 0002: Event occurrence and seat identity

Date: 9 November 2026. Status: selected for the read-only catalog slice.

## Decision

An event API entry represents one performance at one venue and instant, identified
by UUID. Assigned seat identity is `(occurrence_id, seat_id)`; a label such as A1 is
unique within that performance. The same label may appear on other performances.
Use TIMESTAMPTZ for instants and BIGINT minor units for seat prices, with SGD as
the initial currency. Database constraints reject invalid prices and orphan seats.

Catalog owns event metadata and seat definitions. Booking will own a separate
live inventory allocation for these identities, plus reservation/booking records.
An empty booking table cannot be used to conclude availability before that model
exists. No allocation status is exposed by this catalog API.

The chosen initial model repeats seat definitions across performances. A reusable
venue layout is an alternative if catalog administration later needs it; it is
not necessary for one demonstration event. UUIDs provide durable identifiers;
the demo uses fixed synthetic UUIDs for reproducible requests.

## Consequences

Normal SELECTs browse the catalog without allocation locks. Reservation operations
will lock live inventory rows, not the event listing, once M0 contracts are settled.
Current seat prices are catalog offers; checkout must snapshot the actual purchase
price in the booking rather than use mutable catalog prices as purchase history.

Booking/reservation state is distinct from an append-only transition history.
Relevant transitions will be recorded when implementing those workflows. Neither
catalog records nor application logs constitute a complete audit trail.
