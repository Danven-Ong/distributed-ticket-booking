# Scripts

Everyday tools first; one-time upgrade runbooks are at the end.

| Script | Purpose |
| --- | --- |
| [demo.ps1](demo.ps1) | Activate a fresh install, publish the demo concert, buy and cancel a ticket |
| [messaging-quarantine.ps1](messaging-quarantine.ps1) | List, show, replay or resolve a service's quarantined messages; list parked streams, resend or acknowledge their missing sequence, or discard them |
| [messaging-offsets.ps1](messaging-offsets.ps1) | Check consumer positions against retained data; acknowledge lost records for a refused partition |
| [reporting-rebuild.ps1](reporting-rebuild.ps1) | Offline rebuild of Reporting's projections from the fact topics |
| [security-scan.ps1](security-scan.ps1) | Scan executable JARs and project images |
| [m4-cutover/export.ps1](m4-cutover/export.ps1) | Upgrade: read-only Booking/Payment export for the Inventory cutover |
| [m4-cutover/prepare-inventory.cjs](m4-cutover/prepare-inventory.cjs) | Upgrade: build a reviewable Inventory import plan offline (Node.js 24) |
| [m4-cutover/inventory-cutover.ps1](m4-cutover/inventory-cutover.ps1) | Upgrade: import, verify and fence the source, then activate Inventory |
| [m4-cutover/payment-cutover-check.ps1](m4-cutover/payment-cutover-check.ps1) | Upgrade: read-only before/after evidence for the Payment driver cutover |

## Message repair

`messaging-quarantine.ps1` works on one service's quarantine. `List`, `Show` and `Parked`
are read-only, nothing changes without `-Confirm`, and it never edits stored bytes, offsets
or stream positions.

```powershell
./scripts/messaging-quarantine.ps1 -ComposeProject <p> -Service booking|inventory|payment|reporting -Mode <mode> ...
```

**A quarantined message**

1. `-Mode List`, then `-Mode Show -Topic <t> -Partition <n> -Offset <o>` to read the stored
   body and any stream waiting on it. Fix decoding or handling and deploy the consumer.
2. `-Mode Replay ... -Confirm` applies the stored bytes through the service's own listener
   path and resolves the row `REPLAYED`.
   - It works after Kafka has deleted the original and needs no consumer stop; a blocked
     or parked successor then drains in order.
   - An already applied record resolves as a duplicate.
   - A missing predecessor, still-invalid bytes, or an old sequence whose receipt has
     expired is refused with the reason, and the row stays unresolved.
   - Replay oldest first. Rows quarantined before keys were stored need
     `-Key <original key>` (from `Show`).
3. Otherwise `-Mode Resolve -Resolution REPROCESSED|DISCARDED -Note "..." -Confirm`:
   - `REPROCESSED`: the record was re-read after a partition reset, which still works while
     Kafka retains it (and for empty values).
   - `DISCARDED`: no effect is owed. Discarding never advances a stream, so never discard
     to clear a gap.
4. Preserve message and operation IDs. Changed business intent needs a new operation.

**Parked streams.** `-Mode Parked` lists streams waiting on a missing predecessor: the
applied sequence, the sequence it waits for, parked count, oldest age, and where the
missing sequence is (`Missing`, read from the producer's outbox) with the next step:

| Missing | Meaning | Next |
| --- | --- | --- |
| `DRAINING` | The next sequence is itself parked | Nothing; it applies on the next pass |
| `UNPUBLISHED` | The producer has not sent it yet | Wait; usually a quarantined row with that sequence: replay it |
| `PUBLISHED` | Sent, but this consumer never got it (Kafka deleted it unread) | `-Mode Resend` |
| `ABSENT` | Gone everywhere: Kafka and the producer's outbox (kept 21 days) | `-Mode AcknowledgeLost` |
| `UNKNOWN` | Producer database unreachable, or the match is ambiguous | Wait; there is no override |

**Resend** (`PUBLISHED`):

```powershell
-Mode Resend -Source <s> -Aggregate <id> -Confirm
```

- Marks the producer's original outbox rows for the whole gap (the missing sequence up to
  the lowest parked one) unsent. Its relay sends the same bytes again, with the same
  message IDs and sequences.
- The consumer applies them as ordinary late messages and the parked messages drain.
  Nothing is skipped, and a copy that was already applied is an exact duplicate.
- Run it after any partition `Reset` (below), or the resent record waits behind the
  refused position.

**Acknowledge lost** (`ABSENT` only):

```powershell
-Mode AcknowledgeLost -Source <s> -Aggregate <id> -Sequence <n> -AcknowledgeLoss -Note "..." -Confirm
```

- Files a request that the consumer service decides under the stream lock. It refuses
  unless all of these hold:
  - the stream is exactly one short of `<n>`;
  - a later message is parked and none at `<n>`;
  - the gap is older than 15 minutes (`MESSAGING_LOST_SEQUENCE_MIN_GAP_AGE`);
  - no unresolved quarantine row on the topic could be `<n>`.
- Accepted, the stream moves past `<n>` and the parked messages apply without it; the
  request row is the audit record. A refusal is printed: fix the cause and run it again.
- One sequence per request. When Kafka lost several, `Parked` then shows the next one,
  and you acknowledge it in turn.
- A copy of `<n>` arriving later is quarantined, never applied. If a later message needed
  `<n>`'s effect, it fails validation on its turn and moves to quarantine, visibly.

**Discard parked** closes a stream's waiting messages after its aggregate was settled by
hand. Discarding never advances the stream, so messages arriving later for it keep parking.

```powershell
-Mode DiscardParked -Source <s> -Aggregate <id> -Note "..." -Confirm
```

Replay recovers the quarantined record only. Parking keeps one blocked aggregate from
holding its partition, but a partition blocked by something else (a database outage, an
unexpected handler error, a stopped service) longer than topic retention loses unread
records from Kafka, so repair such partitions within 7 days. If that happens anyway, the
consumer refuses the partition instead of skipping ahead (see below).

### Consumer positions

```powershell
./scripts/messaging-offsets.ps1 -ComposeProject <p> -Mode Check [-Group <g>]
```

`Check` is read-only: it lists each group's committed offset per partition beside the log
start. `LOST` means Kafka deleted records the group never read; `MISSING` means the group
has no saved position there. A service logs `Kafka partition refused` and its
`messagingListener` health is DOWN while it holds such a partition paused; its other
partitions keep working.

1. Work out what was lost: the range is printed by `Check` and in the refusal log. A lost
   workflow message leaves a gap in its aggregate's stream; every later message for that
   aggregate parks. Steps 2–4 get the partition moving; step 5 settles those streams.
2. Stop the service, so its group has no active members.
3. Print the reset plan, then add `-Confirm` to move that one partition to the log start.
   The script reads the committed offset back and fails unless it matches.
   ```powershell
   -Mode Reset -Group <g> -Topic <t> -Partition <n> -AcknowledgeLoss -Note "..."
   ```
4. Start the service. The partition resumes from the log start; its health returns UP.
5. Run `messaging-quarantine.ps1 -Mode Parked` on the consumer, then per stream `Resend`
   (the producer still holds the original) or `AcknowledgeLost` (it does not), as described
   under [message repair](#message-repair). A Booking checkout that ran out of status
   queries while its result was missing resumes by itself once the answer drains. Settle
   by hand only what is still in `ACTION_REQUIRED` after that (an inconsistency).

A group's offsets are kept by the broker for 30 days without a commit. Reset never
touches another group, and never runs against a group that still has members.

An Inventory operation that reaches `ACTION_REQUIRED` after 24 status queries resumes
by setting its outcome to `PENDING`, resetting `query_count` and making `next_query_at`
due. A missing result never authorizes a replacement operation or a refund.

## Reporting rebuild

Reporting is rebuilt from `booking.facts.v1` and `payment.facts.v1`, which keep every
version. Checkout is unaffected throughout. With `REPORTING_READ_TOKEN` set:

```powershell
pwsh ./scripts/reporting-rebuild.ps1 -ComposeProject <project> -Confirm
```

Without `-Confirm` it only verifies and prints the target. With it, the script:

1. stops Reporting and requires its group to have no members;
2. resets `reporting-projections-v1` to the earliest offsets and reads every partition's
   committed offset back (the Kafka tool can report a refused reset with exit code 0);
3. runs [`rebuild.sql`](../services/reporting/ops/rebuild.sql), which truncates both
   projections and marks them REBUILDING;
4. restarts Reporting and waits for FRESH.

The reset precedes the truncate, so rerunning after any failure is safe; a failed step
leaves Reporting stopped. Quarantine and its diagnostics are kept. No producer database or
other group is touched.

## Security scans

After starting a disposable stack, run:

```powershell
pwsh ./scripts/security-scan.ps1 -ComposeProject <project>
```

A digest-pinned Trivy scanner checks the five executable JARs and every project image;
reports go to `.cache/security/`. Any HIGH/CRITICAL finding fails the scan, and no
exceptions are approved. Runtime patches live in the POMs and Dockerfiles (patched
Kafka/PostgreSQL images on pinned bases). After changing the PostgreSQL image, verify
both empty-volume initialization and retained-data restart.

## One-time upgrades

These runbooks upgrade data created by earlier releases. A fresh install needs none of
them: [demo.ps1](demo.ps1) performs its one activation step.

### Inventory ownership cutover

Data created before Inventory owned allocation must be migrated once:

1. Stop customer mutations, let financial work converge, then stop all workers and
   old application processes. Take database backups.
2. Run `export.ps1` with explicit Booking/Payment container, database and user
   names, writing to the ignored `backups/` folder.
3. Run `node scripts/m4-cutover/prepare-inventory.cjs <export-dir> <plan.json>` and
   review the plan. It refuses unresolved financial work and preserves IDs, history,
   prices and current ownership.
4. Start only the upgraded Inventory (it starts inactive) and run
   `inventory-cutover.ps1 -Mode Import -Quiesced -PlanFile <plan.json>`.
5. Run `-Mode VerifySource` with the plan and both database targets. It compares the
   source with the export and fences source writes; a mismatch blocks cutover.
6. Start the upgraded Booking with traffic still blocked, then run
   `-Mode Activate -Quiesced`. Verify a purchase and cancellation before reopening traffic.

Before activation, roll back by dropping the `inventory_cutover_fence` triggers and
setting `booking.inventory_cutover_verified.verified=FALSE`; Inventory stays inactive.
**Once Inventory accepts writes, restoring the old source alone is unsafe.** Plan a
verified forward repair instead, and never run both allocators.

### Payment driver cutover

Releases after the Inventory cutover drive Payment only over Kafka. The upgrade is
a quiesced, one-way switch:

1. Stop customer traffic, then stop the old `app` and `payment` containers. Keep
   Kafka, the databases, Inventory and the provider running. Take database backups.
2. Run `payment-cutover-check.ps1 -Mode Snapshot` with the Booking and Payment
   database containers to record unresolved payment requests and attempts.
3. Start the new release. Booking V11 marks HTTP-era requests that still owe a
   command. Payment no longer serves HTTP command routes, so an old Booking binary
   cannot create a financial effect.
4. The reconciliation worker re-sends each owed `RequestPayment`/`RequestRefund`
   with its original ID; Payment converges on the attempt or refund it already has.
5. Run `-Mode Verify` with the same file. It fails if a command was never sent or a
   checkout gained more attempts than its never-accepted requests allow.

Before step 3, roll back by restarting the old images. After Kafka work exists,
roll forward only: restoring old snapshots cannot undo provider effects.

### Messaging retention upgrade

Booking V13, Inventory V3 and Payment V4 require every new receipt to carry its stream.
This is a deliberate fence: a previous version of these services cannot record a
receipt, so each message it reads rolls back and its partition retries without
committing the offset. Nothing is lost or quarantined, but that consumer makes no
progress until it runs the new version.

1. Take database backups. Stop every Booking, Inventory and Payment instance of the
   previous version; Kafka, the databases and Reporting can keep running.
2. Start the new release. Flyway applies the migration at startup and records each
   stream's applied sequence as its `legacy_through` boundary.
3. Verify that consumer lag drains and a purchase and cancellation succeed.

An instance of the previous version left running stalls safely until it is replaced.
After step 2, roll forward only: the old version cannot consume, and restoring backups
is safe only before the new release has processed a message (it discards later receipts,
and cannot undo provider calls). Later releases keep the previous version compatible.
