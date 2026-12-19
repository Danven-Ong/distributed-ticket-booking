# Performance baseline

How fast the system is today, before any tuning. Measured on 19 December 2026 at commit
`08964ff`, with no change to the services.

**In short:** the system completes about **1.75 ticket purchases per second**. Below that, half
of purchases confirm within 1.6 s and 95% within 2.2 s. Above it, purchases queue for Payment's
background worker, while the laptop stays about 85% idle. Browsing holds to about **100 visits
per second**, where Inventory's seat availability query becomes the limit.

## Setup

- One laptop (Ryzen 7 7735U, 16 threads; 7.7 GB of memory for Docker) runs everything: one copy
  of each service, five PostgreSQL databases, one Kafka broker and the load generator (k6).
- Customers arrive at a fixed rate even when the system is slow, as in a real sale.
- Each purchase holds two seats of its own, checks out and waits until it is confirmed. Every
  tenth one then cancels and waits for the refund.
- "Completed" counts confirmed purchases, not `202 Accepted` replies.
- The payment provider is simulated and answers quickly, so a real one would be slower.

A run counts only if every customer arrived, all work finished, no seat was sold twice, charges
match the provider's records, and the laptop did not run out of CPU or memory.

## Buying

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

### What limits it

`PaymentRecoveryWorker` takes one payment or refund, finishes it, then waits 500 ms. That allows
just under two per second, and one purchase in ten also needs a refund.

| At 2.3 purchases per second | p50 | p95 |
| --- | --- | --- |
| Wait for Payment's worker | 48–54 s | 79–91 s |
| Wait in Booking's outbox, workflow messages | 0.2 s | 0.3–0.7 s |

The outbox relay was the expected limit and was not: it sends a message in about 10 ms, of
which about 6 ms is Kafka. It did carry more traffic as the queue grew, about 20 workflow
messages per second instead of the 5 at 1.7 purchases per second.

The outbox relay could become the next limit once Payment is faster. These runs do not show where.

## Browsing

One visit loads the event list, one event's 200 seats and their live availability. The stages
last 60 s each and come from two runs.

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

## Run it

Needs Docker Desktop and PowerShell 7, with no other containers running:

```powershell
./load-tests/run.ps1 -Test Smoke    # about 5 minutes
./load-tests/run.ps1 -Test Limit    # also Steady, Browse and Mixed
```

Each run uses its own Compose project, ports and volumes, then removes them. Results go to
`.cache/load-tests/`.
