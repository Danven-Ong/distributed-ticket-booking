# Scripts

Tools for running and repairing the system. To upgrade data from an earlier release, see
[one-time upgrades](cutover/README.md).

| Script | Purpose |
| --- | --- |
| [demo.ps1](demo.ps1) | Activate a fresh install, publish the demo concert, buy and cancel a ticket |
| [messaging-quarantine.ps1](messaging-quarantine.ps1) | Repair messages that could not be applied, or that are waiting for a missing one |
| [messaging-offsets.ps1](messaging-offsets.ps1) | Check whether Kafka deleted messages before a service read them, and restart from the oldest one left |
| [reporting-rebuild.ps1](reporting-rebuild.ps1) | Rebuild Reporting's data from Kafka |
| [security-scan.ps1](security-scan.ps1) | Scan the built JARs and images for known vulnerabilities |

## Message repair

`messaging-quarantine.ps1` works on one service at a time. `List`, `Show` and `Parked` only read, and
nothing changes without `-Confirm`. It never edits stored bytes, offsets or stream positions.

```powershell
./scripts/messaging-quarantine.ps1 -ComposeProject <p> -Service booking|inventory|payment|reporting -Mode <mode> ...
```

The shorter commands below are the end of this line.

### A quarantined message

1. `-Mode List`, then `-Mode Show -Topic <t> -Partition <n> -Offset <o>` to read the stored
   body and any stream waiting on it. Fix decoding or handling and deploy the consumer.
2. `-Mode Replay ... -Confirm` applies the stored bytes through the service's own listener
   path and resolves the row `REPLAYED`.
   - It works after Kafka has deleted the original and needs no consumer stop; a blocked
     or parked successor then drains in order.
   - An already applied record resolves as a duplicate.
   - A missing predecessor, still-invalid bytes, or an old sequence whose receipt has
     expired is refused with the reason, and the row stays unresolved.
   - It recovers only that message. Replay oldest first. Rows quarantined before keys were stored need
     `-Key <original key>` (from `Show`).
3. Otherwise `-Mode Resolve -Resolution REPROCESSED|DISCARDED -Note "..." -Confirm`:
   - `REPROCESSED`: the record was re-read after a partition reset, which still works while
     Kafka retains it (and for empty values).
   - `DISCARDED`: no effect is owed. Discarding never advances a stream, so never discard
     to clear a gap.
4. Preserve message and operation IDs. Changed business intent needs a new operation.

### Parked streams

`-Mode Parked` lists streams waiting on a missing predecessor: the
applied sequence, the sequence it waits for, parked count, oldest age, and where the
missing sequence is (`Missing`, read from the producer's outbox) with the next step:

| Missing | Meaning | Next |
| --- | --- | --- |
| `DRAINING` | The next sequence is itself parked | Nothing; it applies on the next pass |
| `UNPUBLISHED` | The producer has not sent it yet | Wait; usually a quarantined row with that sequence: replay it |
| `PUBLISHED` | Sent, but this consumer never got it (Kafka deleted it unread) | `-Mode Resend` |
| `ABSENT` | Gone everywhere: Kafka and the producer's outbox (kept 21 days) | `-Mode AcknowledgeLost` |
| `UNKNOWN` | Producer database unreachable, or the match is ambiguous | Wait; there is no override |

#### Resend (`PUBLISHED`)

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

#### Acknowledge lost (`ABSENT` only)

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

#### Discard parked

Closes a stream's waiting messages after its aggregate was settled by hand. Discarding never advances
the stream, so messages arriving later for it keep parking.

```powershell
-Mode DiscardParked -Source <s> -Aggregate <id> -Note "..." -Confirm
```

## Consumer positions

**Repair a blocked partition within 7 days.** One stuck aggregate never holds up its partition, but a
database outage, an unexpected handler error or a stopped service does. If that lasts longer than Kafka
keeps messages, unread ones are deleted. The consumer then refuses the partition instead of skipping ahead.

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
