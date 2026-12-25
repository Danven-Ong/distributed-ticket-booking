# One-time upgrades

Steps for upgrading data created by earlier releases. **A fresh install needs none of them**:
[demo.ps1](../demo.ps1) does its one activation step.

| Script | Purpose |
| --- | --- |
| [export.ps1](export.ps1) | Read-only Booking/Payment export for the Inventory cutover |
| [prepare-inventory.cjs](prepare-inventory.cjs) | Build a reviewable Inventory import plan offline (Node.js 24) |
| [inventory-cutover.ps1](inventory-cutover.ps1) | Import, verify and fence the source, then activate Inventory |
| [payment-cutover-check.ps1](payment-cutover-check.ps1) | Read-only before/after evidence for the Payment driver cutover |

## Inventory ownership cutover

Data created before Inventory owned allocation must be migrated once:

1. Stop customer mutations, let financial work converge, then stop all workers and
   old application processes. Take database backups.
2. Run `export.ps1` with explicit Booking/Payment container, database and user
   names, writing to the ignored `backups/` folder.
3. Run `node scripts/cutover/prepare-inventory.cjs <export-dir> <plan.json>` and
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

## Payment driver cutover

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

## Messaging retention upgrade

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
