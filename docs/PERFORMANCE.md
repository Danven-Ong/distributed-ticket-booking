# Performance

How many ticket purchases the system completes, what limited it at each step, and what each fix
changed.

| | 1. Starting point | 2. Payment fixed | 3. Relay fixed | 4. Two copies of Booking |
| --- | --- | --- | --- | --- |
| Confirmed by three valid runs, per second | about 1.75 | **8** | not repeated | not repeated |
| Best seen in one run, per second | 1.5 | 10 | 20 | 20 |
| What limited it | Payment's worker | Booking's message relay | Booking and its database | the same, past 20 |

**8 per second is the rate to rely on.** 20 is the best seen, in single runs where the laptop ran
out of memory, so it is not confirmed. Buyers wait about 1.6 s for confirmation (p50) whenever the
system keeps up.

Measured on 19 and 20 December 2026.

## Setup

- One laptop (Ryzen 7 7735U, 16 threads; 7.7 GB of memory for Docker) runs everything: one copy
  of each service unless stated, five PostgreSQL databases, one Kafka broker and the load generator (k6).
- Customers arrive at a fixed rate even when the system is slow, as in a real sale.
- Each purchase holds two seats of its own, checks out and waits until it is confirmed. Every
  tenth one then cancels and waits for the refund.
- "Completed" counts confirmed purchases, not `202 Accepted` replies.
- The payment provider is simulated and answers quickly, so a real one would be slower.

A run counts only if every customer arrived, all work finished, no seat was sold twice, charges
match the provider's records, and the laptop did not run out of CPU or memory. Running out of
memory means Docker had to move memory to disk, which slows everything down. It happened in most
runs above 10 per second; the load generator alone used about 1.8 GB.

## 1. Starting point: about 1.75 per second

Four-minute runs, three per rate, each after a 45 s warm-up. Ranges show the three runs.

| Arriving per second | Completed per second | Confirmed, p50 | Confirmed, p95 | Payments waiting at the end |
| --- | --- | --- | --- | --- |
| 1.2 | 1.20 | 1.6 s | 2.1 s | 0–1 |
| 1.7 | 1.68–1.70 | 1.6 s | 2.1 s | 0–1 |
| 2.3 | 1.72–1.78 | 50–57 s | 82–94 s | 148–164 |

A separate run that raised the rate in 90 s steps found the same edge: 1.5 per second kept up,
1.75 was slower but stable (p50 2.6 s), and at 2.0 the queue grew.

All nine runs were valid: every purchase was confirmed in the end, with no seat sold twice and
no double charge or refund.

### What limited it

`PaymentRecoveryWorker` took one payment or refund, finished it, then waited 500 ms. That allowed
just under two per second, and one purchase in ten also needs a refund.

| At 2.3 purchases per second | p50 | p95 |
| --- | --- | --- |
| Wait for Payment's worker | 48–54 s | 79–91 s |
| Wait in Booking's outbox, workflow messages | 0.2 s | 0.3–0.7 s |

The outbox relay was the expected limit and was not: it sends a message in about 10 ms, of
which about 6 ms is Kafka. It did carry more traffic as the queue grew, about 20 workflow
messages per second instead of the 5 at 1.7 purchases per second.

## 2. Fix: Payment's worker, to 8 per second

The worker used to rest 500 ms after every payment. It now rests only when nothing is waiting, and
five run side by side.

Three-minute runs at 8 and 11 per second, three per rate, each after a 45 s warm-up.

| Arriving per second | Completed per second | Confirmed, p50 | Confirmed, p95 | Result |
| --- | --- | --- | --- | --- |
| 8 | 8.01 in all three | 1.6 s | 2.1 s | Valid; every purchase confirmed |
| 11 | 4.2–5.4 | 12–53 s | 125–141 s | **Not valid: the laptop ran out of memory**; 43–66% of holds rejected |

In a separate run that raised the rate every minute, 10 per second kept up (9.9 completed) and
12 did not (8.6). An earlier copy of that run was not valid (the laptop ran out of memory and
three customers never arrived) and already fell behind at 10, so 8 is the rate to rely on.

No run sold a seat twice, or charged or refunded anyone twice, including the overloaded ones.

### What each change gave

Each rate was held for 60 or 90 s, one run per setup. With the slow provider, every call takes
an extra 0.3 s; a payment makes two calls.

| Keeps up to, purchases per second | Fast provider | 0.3 s per call |
| --- | --- | --- |
| Old worker | about 1.75 | about 0.8 |
| One worker, rests only when idle | about 10 | about 1.5 |
| Five workers, rest only when idle | 8–10 | about 7 |

Resting only when idle is the whole gain when the provider answers at once. With a realistic
delay a worker spends its time waiting for replies, and five workers are what helps.

### What limited it next

**Booking's outbox relay**, which sends Booking's saved messages to Kafka one at a time.

| Wait, p50 | 8 per second | 11 per second |
| --- | --- | --- |
| Payment's workers | 0.2 s | 0.2 s |
| Booking's outbox, workflow messages | 0.1 s | 16–33 s |

- **Overload makes it slower, not just full.** At 11 per second it completed less than at 8.
  Sending a message also took about twice as long as the outbox grew.
- **Waiting too long rejects holds.** Inventory refuses a hold request older than 28 s, so once
  the outbox falls that far behind, new holds are rejected (`COMMAND_TOO_OLD`).
- **Reporting falls behind first.** The relay sends customer messages before Reporting's, so
  Reporting got almost nothing during overload and caught up afterwards.

## 3. Fix: Booking's message relay, up to 20 per second

Load tests showed the relay falling behind, and once about 1,000 buyers were waiting it never
caught up: their status checks, about 500 a second, kept Booking too busy to send the messages that
would finish their orders.

| Found | Fixed |
| --- | --- |
| The relay rested 200 ms after every batch | It rests only when nothing is waiting, or after an error |
| Picking the next message read every waiting message | It takes the oldest eligible one and stops |
| It queued for the same 10 database connections as every web request | It has 2 connections of its own |
| A status check read a whole table, twice | An index, and one lookup |

With the rate rising every minute after a one-minute warm-up, one copy of Booking kept up to 20
per second (19.9 completed, p50 1.6 s) and fell behind at 22 (15.0, p50 12.9 s). This was one run, and
**not valid: the laptop ran out of memory**, though every customer arrived and every purchase was
confirmed. So 20 is the best seen, not a confirmed rate. An earlier rising run, before the last two
fixes, was valid and kept up to 18.

**Known limit: 14 per second straight after startup.** Java is slow until it warms up, so a backlog
builds. It recovered in two of three such runs (none of three before the last two of these fixes).

## 4. Load balancer: two copies of Booking

Nginx shares requests between two copies of Booking, which share one database. The same rising run
as in step 3, with one copy and with two:

| Arriving per second | One copy: completed, p50 | Two copies: completed, p50 |
| --- | --- | --- |
| 8–18 | all of them, 1.6 s | all of them, 1.6 s |
| 20 | 19.9, 1.6 s | 19.9, 1.6 s |
| 22 | 15.0, 12.9 s | 18.5, 4.2 s |

- **A second copy does not raise the limit here**, because everything shares one laptop and one
  database. It slows down less past the limit, and Reporting stays up to date at 20 per second,
  where one copy leaves it about 3,400 messages behind.
- **Neither run is valid: the laptop ran out of memory**, far more with two copies. Every
  customer arrived and every purchase was confirmed.

### Losing a copy (valid)

At 4 purchases per second, one of the two copies was killed for 60 s and then restarted.

| | Result |
| --- | --- |
| Purchases | All 901 confirmed |
| Errors seen by customers | None; Nginx sent their requests to the other copy |
| Seats sold twice, double charges | None |
| Longest wait for confirmation | 57 s, for orders caught by the crash; about 2 s again after 60 s |

Kafka takes up to 45 s to give a dead copy's share of messages to the other one, so those orders
pause and then finish. A hold request that waits more than 28 s is rejected, though none was in this run.

## Browsing

Measured before the fixes and the load balancer, and to be measured again before Redis is added.
It held to about 100 visits per second.

One visit loads the event list, one event's 200 seats and their live availability. The stages
last 60 s each and come from two runs. The second one (100 started cold, 120 and 140) ran on
battery, so its times are worse than they would be plugged in.

| Visits per second | Availability, p50 | Availability, p95 | Availability requests failed |
| --- | --- | --- | --- |
| 25 | 42 ms | 70 ms | 0% |
| 50 | 46 ms | 75 ms | 0% |
| 100, load raised gradually | 65 ms | 103 ms | 0% |
| 100, started cold | 329 ms | 1.8 s | 3% |
| 120 | 1.4 s | 2.1 s | 21% |
| 140 | 2.9 s | 4.1 s | 50% |

- The event list and seat pages stayed under 7 ms at p95 up to 100 visits per second when the
  load rose gradually.
- The limit is the availability query. Inventory's database used about 9 of 16 CPU threads, close
  to one for each of its 10 connections. Booking gives up on Inventory after 2 s, which is the
  likely cause of the failures.
- **Both runs were marked invalid**, because past the limit so many visitors were waiting that
  some never arrived. Rates of 120 and above show that the system is overloaded, not exact times.
- Starting straight at 100 per second failed 83% of availability requests during the 45 s
  warm-up, so a sudden rush is worse than the table suggests.

### Browsing and buying together

With 50 visits and 1.2 purchases per second for four minutes, buying was as fast as without
browsing (p50 1.6 s, p95 2.1 s) and no browsing request failed. This was one run, below both limits.

## Limits of these numbers

- The load generator shares the laptop with the system, and nothing crosses a real network.
- Runs last minutes, not hours, and start with nearly empty databases.
- Customers never compete for the same seat.
- Mixed load near either limit was not tested.
- A real payment provider may be slower than 0.3 s per call, or limit how many calls it accepts.

## Run it

Needs Docker Desktop and PowerShell 7, with no other containers running:

```powershell
./load-tests/run.ps1 -Test Smoke    # about 5 minutes
./load-tests/run.ps1 -Test Limit    # also Steady, Browse and Mixed
./load-tests/run.ps1 -Test Crash    # kills one copy of Booking while customers buy
./load-tests/run.ps1 -Test Limit -Copies 1 -Workers 1 -ProviderDelayMs 300
```

Each run uses its own Compose project, ports and volumes, then removes them. Results go to
`.cache/load-tests/`.
