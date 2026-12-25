# Performance

How much load the system handles, what limited it, and what each fix changed. Everything ran on one laptop.

| Test | Before | After | What fixed it |
| --- | --- | --- | --- |
| Purchases per second | about 1.75 | **8** | Faster payment worker |
| Purchases per second, next fix | 8 | up to 20* | Faster message relay |
| Browsing visits per second | 100 | **400** | Better query and a Redis cache |
| Purchases finished per second in a rush of 30 buyers | about 3* | **10** | Rate limits |

\* The laptop ran out of memory in these runs, so the numbers are not confirmed. **8 purchases per second
is the rate to rely on**: three valid runs reached it.

Buyers wait about 1.6 s for confirmation (p50) whenever the system keeps up.

**p50** means half of the requests took this long or less; **p95** means 95% did.

## Setup

- One laptop (Ryzen 7 7735U, 16 threads; 7.7 GB of memory for Docker) runs everything: one copy
  of each service unless stated, five PostgreSQL databases, one Kafka broker and the load generator (k6).
- Customers arrive at a fixed rate even when the system is slow, as in a real sale.
- Each purchase holds two seats of its own, checks out and waits until it is confirmed. Every
  tenth one then cancels and waits for the refund.
- "Completed" counts confirmed purchases, not `202 Accepted` replies.
- **Warm-up:** speeds and waiting times are measured after 45 to 60 s of warm-up, because Java is slow at
  first. Straight after startup, Booking can fall behind at 14 purchases per second.
- Measured in December 2026: purchases on the 19th and 20th, browsing on the 22nd, rate limits on the 24th.

**A run is valid only if** every customer arrived, all work finished, no seat was sold twice, charges
match the provider's records, and the laptop did not run out of CPU or memory. Most runs above 10 per
second ran out of memory, which slows everything down.

## 1. Starting point: about 1.75 per second

Four-minute runs, three per rate. Ranges show the three runs.

| Arriving per second | Completed per second | Confirmed, p50 | Confirmed, p95 | Payments waiting at the end |
| --- | --- | --- | --- | --- |
| 1.2 | 1.20 | 1.6 s | 2.1 s | 0–1 |
| 1.7 | 1.68–1.70 | 1.6 s | 2.1 s | 0–1 |
| 2.3 | 1.72–1.78 | 50–57 s | 82–94 s | 148–164 |

All nine runs were valid. However fast customers arrived, it finished about 1.75 purchases per second at most.

### What limited it

`PaymentRecoveryWorker` took one payment or refund, finished it, then waited 500 ms. That allowed
just under two per second, and one purchase in ten also needs a refund.

| At 2.3 purchases per second | p50 | p95 |
| --- | --- | --- |
| Wait for Payment's worker | 48–54 s | 79–91 s |
| Wait in Booking's outbox, workflow messages | 0.2 s | 0.3–0.7 s |

The message relay was the first suspect, but messages waited only 0.2 s for it. The real queue was at
Payment's worker.

## 2. Fix: Payment's worker, to 8 per second

The worker used to rest 500 ms after every payment. It now rests only when nothing is waiting, and
five run side by side.

Three-minute runs at 8 and 11 per second, three per rate.

| Arriving per second | Completed per second | Confirmed, p50 | Confirmed, p95 | Result |
| --- | --- | --- | --- | --- |
| 8 | 8.01 in all three | 1.6 s | 2.1 s | Valid; every purchase confirmed |
| 11 | 4.2–5.4 | 12–53 s | 125–141 s | **Not valid: the laptop ran out of memory**; 43–66% of holds rejected |

In steps 1 and 2, no run sold a seat twice, or charged or refunded anyone twice, even when overloaded.

### What each change gave

Each rate was held for 60 or 90 s, one run per setup. With the slow provider, every call takes
an extra 0.3 s; a payment makes two calls.

| Keeps up to, purchases per second | Fast provider | 0.3 s per call |
| --- | --- | --- |
| Old worker | about 1.75 | about 0.8 |
| One worker, rests only when idle | about 10 | about 1.5 |
| Five workers, rest only when idle | 8–10 | about 7 |

With a fast provider, resting only when idle is the whole gain. With a realistic delay, a worker spends
its time waiting for replies, so five workers are what helps.

### What limited it next

**Booking's outbox relay**, which sends Booking's saved messages to Kafka one at a time.

| Wait, p50 | 8 per second | 11 per second |
| --- | --- | --- |
| Payment's workers | 0.2 s | 0.2 s |
| Booking's outbox, workflow messages | 0.1 s | 16–33 s |

- **Overload makes it slower, not just full.** It completed less at 11 per second than at 8.
- **Waiting too long rejects holds.** Inventory refuses a hold request older than 28 s.

## 3. Fix: Booking's message relay, up to 20 per second

When many buyers were waiting, their status checks kept Booking too busy to send the messages that would
finish their orders, so the relay never caught up.

| Found | Fixed |
| --- | --- |
| The relay rested 200 ms after every batch | It rests only when nothing is waiting, or after an error |
| Picking the next message read every waiting message | It takes the oldest eligible one and stops |
| It queued for the same 10 database connections as every web request | It has 2 connections of its own |
| A status check read a whole table, twice | An index, and one lookup |

With the rate rising every minute, one copy of Booking kept up to 20 per second (p50 1.6 s) and fell behind
at 22.

- **This was one run, and not valid: the laptop ran out of memory.** Every customer still arrived and
  every purchase was confirmed. An earlier valid run, before the last two fixes, kept up to 18.

## 4. Load balancer: two copies of Booking

After step 3, Booking and its database were the limit, so the next step was a second copy of Booking. Nginx
shares requests between the two, and both use the same database. This is the same rising run as in step 3:

| Arriving per second | One copy: completed per second, p50 | Two copies: completed per second, p50 |
| --- | --- | --- |
| 8–18 | all, 1.6 s | all, 1.6 s |
| 20 | 19.9, 1.6 s | 19.9, 1.6 s |
| 22 | 15.0, 12.9 s | **18.5, 4.2 s** |

- **A second copy does not raise the limit here**, because everything shares one laptop and one
  database. It only slows down less past the limit.
- **Neither run is valid: the laptop ran out of memory.** Every customer arrived and every purchase was
  confirmed.

### Losing a copy (valid)

At 4 purchases per second, one of the two copies was killed for 60 s and then restarted.

| | Result |
| --- | --- |
| Purchases | All 901 confirmed |
| Errors seen by customers | None; Nginx sent their requests to the other copy |
| Seats sold twice, double charges | None |
| Longest wait for confirmation | 57 s, for orders caught by the crash; about 2 s again after 60 s |

Kafka takes up to 45 s to give a dead copy's share of messages to the other one, so those orders
pause and then finish.

## Browsing

One visit loads the event list, one event's 200 seats and their live availability. Availability was always
the slow part.

Measured with two copies of Booking and 50 events, 60 s at each rate. The load generator ran on Windows,
outside Docker, so compare these numbers only with each other. Each cell shows p95, then the % of
requests that failed.

| Visits per second | Original: p95, % failed | Faster query: p95, % failed | Faster query + Redis: p95, % failed |
| --- | --- | --- | --- |
| 100 | 160 ms, 0% | 11 ms, 0% | 14 ms, 0% |
| 150 | 2.0 s, 95% | 12 ms, 0% | 12 ms, 0% |
| 200 | 2.1 s, 100% | 13 ms, 0% | 12 ms, 0% |
| 300 | not run (100% failed at 200) | 18 ms, 0% | 12 ms, 0% |
| 400 | not run (100% failed at 200) | 2.4 s, 4.7% | **13 ms, 0%** |

**1. The query.** The database sorted and grouped the seats by the event's whole saved text. Collecting the
seats in a subquery avoids that: 3.4 ms instead of about 20 ms.

**2. The cache.** Both copies of Booking share each event's availability in Redis for up to one second.

At 400 visits per second:

| CPU used (100% = one core) | Without Redis | With Redis |
| --- | --- | --- |
| Inventory's database | 277% | **23%** |
| Inventory's service | 179% | **17%** |

400 is the highest rate tested, not the limit. A second run gave the same result.

### Browsing and buying together

With 50 visits and 1.2 purchases per second, buying was as fast as without browsing. This was one run,
below both limits.

## Too many buyers: rate limits

Without a limit, a rush makes the system finish less, not more. So Booking lets 10 new holds per second
through in total, and 10 at once per customer, then one every 6 s. The rest get a quick 429 with a
time to retry ([how it works](SYSTEM_DESIGN.md#architecture)). Customers who already hold seats are never
refused.

Measured with two copies of Booking and the load generator on Windows. Refused buyers gave up instead of
retrying.

### A rush

8 buyers per second for a minute, 30 for two minutes, then 8 again for two minutes.

| During the rush | Without limits, two runs (laptop ran out of memory) | With limits (valid) |
| --- | --- | --- |
| Purchases finished per second | 3.3–3.4 | **10.0** |
| Confirmed, p50 | 87–102 s | **1.6 s** |
| Confirmed, p95 | about 176 s | **2.1 s** |
| Refused | none | 2,392 of 3,601, within 16 ms (p95) |
| The two minutes afterwards, p50 | 120–138 s | **1.6 s** |

Without a limit, every buyer gets in and the queue keeps growing. Seat requests that wait over 28 s are
rejected, and waiting buyers' status checks slow everything further.

The runs without limits show the collapse, not an exact speed: many buyers never arrived because earlier
ones were still waiting.

### One greedy customer (both runs valid)

One account asks for seats 50 times a second while others buy at 4 per second.

| | Without limits | With limits |
| --- | --- | --- |
| Greedy requests let through | all 4,501 | **24** |
| Everyone else's purchases, p50 | 24.5 s | **1.6 s** |

### 200 customers want the same two seats (both runs valid)

| | Without limits | With limits |
| --- | --- | --- |
| Customers who got the seats | **1** | **1** |
| Told the seats were taken | 199 | 11 |
| Told to try again | none | 188 |
| Winner's wait for confirmation | 5.9 s | 1.6 s |

## Limits of these numbers

- The load generator shares the laptop with the system, and nothing crosses a real network. It ran
  inside Docker for steps 1 to 4 and on Windows for browsing and the rate limits.
- Runs last minutes, not hours, and start with nearly empty databases.
- Customers compete for the same seat only in the test of 200 customers.
- The rate limit tests ran once each per setup, apart from reruns of runs that were not valid.
- Some browsing visitors were never sent, so those runs miss the strict check above: about 14 with Redis,
  nearly all during the warm-up, and hundreds in the overloaded runs without it.
- Browsing and buying together was not tested near either limit.
- The payment provider is simulated. A real one may be slower than 0.3 s per call, or limit how many
  calls it accepts.

## Run it

Needs Docker Desktop and PowerShell 7, with no other containers running:

```powershell
./load-tests/run.ps1 -Test Smoke    # about 5 minutes
./load-tests/run.ps1 -Test Limit    # also Steady, Browse and Mixed
./load-tests/run.ps1 -Test Crash    # kills one copy of Booking while customers buy
./load-tests/run.ps1 -Test Overload -RateLimit    # also Greedy and SameSeats; limits are off without the switch
./load-tests/run.ps1 -Test Limit -Copies 1 -Workers 1 -ProviderDelayMs 300
```

Each run uses its own Compose project, ports and volumes, then removes them. Results go to
`.cache/load-tests/`.
