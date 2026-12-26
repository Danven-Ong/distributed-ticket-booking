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

1. **Look at it:** `-Mode List`, then `-Mode Show -Topic <t> -Partition <n> -Offset <o>`. `Show` prints the
   stored message and any stream waiting on it.
2. **Fix the cause** and deploy the service.
3. **Try it again:** `-Mode Replay ... -Confirm`. It replays only that message, so start with the oldest.
4. **If it cannot be replayed, close it:** `-Mode Resolve -Resolution <r> -Note "..." -Confirm`.

| Resolution | Use when |
| --- | --- |
| `REPROCESSED` | The message, including an empty one, was read again after a partition reset. Only possible while Kafka still has it |
| `DISCARDED` | It no longer needs any effect. Never use it to clear a gap: the stream stays where it is |

Good to know:

- Replay works after Kafka has deleted the original, and the service keeps running. Messages waiting
  behind it then apply in order.
- Replaying a message that was already applied is safe: it counts as a duplicate.
- Replay is refused, with the reason, if an earlier message is missing, the message is still invalid, or
  it is too old to check for duplicates. It then stays unresolved.
- Messages saved before keys were stored need `-Key <original key>` (from `Show`).
- Keep the original message and operation IDs. If the request itself changed, create a new operation.

### Parked streams

`-Mode Parked` lists streams waiting for a missing message: the last sequence applied, the one it waits
for, and how many messages are parked and for how long. `Missing` says where that message is:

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

- The producer sends the original messages again, with the same IDs, for the whole gap.
- The consumer applies them, then the parked messages. Nothing is skipped, and a message that was already
  applied counts as a duplicate.
- If the partition also needs a `Reset` (below), do that first, or the resent messages wait behind it.

#### Acknowledge lost (`ABSENT` only)

```powershell
-Mode AcknowledgeLost -Source <s> -Aggregate <id> -Sequence <n> -AcknowledgeLoss -Note "..." -Confirm
```

This skips message `<n>` for good. The service refuses unless all of these hold:

- the stream is waiting for exactly `<n>`;
- a later message is parked, and `<n>` itself is not;
- the gap is older than 15 minutes (`MESSAGING_LOST_SEQUENCE_MIN_GAP_AGE`);
- no unresolved quarantined message on the topic could be `<n>`.

Once accepted, the parked messages apply without it, and the request is kept as the audit record. If it is
refused, fix the printed reason and run it again.

- Each request covers one message. If several were lost, `Parked` shows the next one.
- If `<n>` turns up later, it is quarantined, not applied.
- A later message that needed `<n>` fails validation and is quarantined too.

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

`Check` only reads. It compares each group's saved position with the oldest message Kafka still has:

| Result | Meaning |
| --- | --- |
| `LOST` | Kafka deleted messages the group never read |
| `MISSING` | The group has no saved position there |

While a service refuses a partition, it logs `Kafka partition refused` and its `messagingListener` health is
DOWN. Its other partitions keep working. To repair one:

1. **Work out what was lost:** `Check` and the refusal log both print the range. Later messages for the
   affected streams will park; step 5 settles them.
2. **Stop the service**, so its group has no active members.
3. **Reset the partition** to the oldest message Kafka has. Without `-Confirm` this only prints the plan;
   with it, the script also checks that the new position was saved.
   ```powershell
   -Mode Reset -Group <g> -Topic <t> -Partition <n> -AcknowledgeLoss -Note "..."
   ```
4. **Start the service.** The partition resumes and its health returns to UP.
5. **Settle the parked streams:** run `messaging-quarantine.ps1 -Mode Parked` on the consumer, then `Resend`
   or `AcknowledgeLost` for each stream, as in [message repair](#message-repair).

Good to know:

- Reset never touches another group, and never runs while the group still has members.
- Kafka keeps a group's saved position for 30 days without a commit.
- A Booking checkout that ran out of status queries resumes by itself once the missing result arrives.
  Settle by hand only what is still in `ACTION_REQUIRED` after that.
- An Inventory operation in `ACTION_REQUIRED` after 24 status queries resumes once you set its outcome to
  `PENDING`, reset `query_count` and make `next_query_at` due.
- A missing result never authorizes a replacement operation or a refund.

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
