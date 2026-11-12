# Checkout verification

Architecture scope: these results verify the earlier local implementation.
The subsequently selected separate payment service is now implemented locally;
its independent [service verification](payment-service-verification.md) records
the new topology's tests. Counts below remain evidence for the earlier topology.

12 November 2026, Asia/Singapore. Local uncommitted checkout increment on
feat/checkout, based on main bdfceb7. Existing documentation edits from the
roadmap review were preserved. No checkout commit, push, hosted CI or merge is
claimed. Java 25.0.5, Maven 3.10.0, Spring Boot 4.1.2, PostgreSQL 18.6-alpine,
Windows host and Docker Desktop Linux engine 29.9.1.

## Final observed results

| Check | Result |
| --- | --- |
| Full offline Maven verify, reservation.benchmark=true | BUILD SUCCESS, 2 unit + 40 PostgreSQL integration tests, zero failures/errors/skips; completed 12:16:58 Singapore time |
| CheckoutIT | 14 tests, real HTTP through two app contexts/pools and a separate simulator HTTP server/database |
| Creation and retry concurrency | Eight creation requests converge on one checkout; eight mixed-key try-again requests converge on one successor |
| Sequential attempts | Two confirmed declines then success, distinct payment IDs, immutable amount/deadline, old-key/predecessor replay cannot advance generations |
| Payment authority | Simulator rejects changed purchase binding; database trigger rejects DECLINED -> SUCCEEDED; unauthenticated simulator reads rejected |
| Price/ownership | Client owner/amount ignored, catalog price edits do not change saved prices, cross-user denial and CSRF checks |
| Permanent inventory | Confirmation owns all seats after hold expiry, blocks reacquisition and rejects hold release |
| Lost response/restart | Accepted payment response suppressed; pending attempt blocks new attempts; simulator and app context restart; same ID confirms |
| Real HTTP timeout | Forwarding proxy commits external payment then stalls beyond two seconds; hold release proceeds during the stalled response; same payment ID reconciles to refund |
| Late success and compensation | Expire/reacquire two seats, materialize delayed success, lose refund response, reconcile to one REFUNDED ledger row; replacement pointers unchanged |
| Races | Eight release-versus-two-worker races: one confirmed booking or refund; no duplicate ledger row/booking effect |
| Post-lock time | PostgreSQL blocker delays confirmation until hold deadline; fresh database-time check refuses booking and refunds |
| Failure recovery | Temporary simulator outage recovers automatically; injected old phase age exhausts budget visibly; documented operator reset resumes the same ID |
| Durable coordination | Database rejects a second unresolved attempt; concurrent due-work claims lease one ID; expired lease is reclaimable |
| Fresh migration | Testcontainers application database migrates through V5; separate simulator database through its V1 |
| Existing migration | Compose preserves existing application volume and applies exactly V4 -> V5 |
| Container stack | Compose validation/build/up --wait passed; app, simulator and two independent databases healthy |
| Container API | checkout-smoke.ps1 passed authenticated two-seat checkout, stable replay, scheduled recovery, CONFIRMED booking, server amount and unchanged deadline |
| Runtime | App UID 10001; persisted application Flyway version 5 |

Final review moved the worker's SQL wait limits before its first checkout-row
lock so that checkout-lock waits receive the same bounds as inventory waits.
After that adjustment, targeted Maven verify passed 2 unit + all 14 CheckoutIT
tests again with zero failures/errors/skips, completing at 12:20:07 Singapore time.
The full-suite/baseline counts above describe the immediately preceding run.
The app image was then rebuilt from the final source and restarted healthy,
preserving the application database and running simulator. Changed/new-file
whitespace checks, local Markdown links and git diff --check passed.

The actual-timeout test stalls a response after the external commit, rather than
merely returning a pending business status. Delayed-business-outcome tests move
the simulator's completion timestamp to avoid minute-long sleeps. Exhaustion
tests inject an old durable phase timestamp; they do not wait two real minutes.
Restart tests recreate the simulator HTTP server and one application context,
retaining the independent PostgreSQL databases; they are not host-kill or database
failover tests. The container smoke exercises the production scheduled worker.

## Repeated reservation baseline

Same finite-cohort ReservationIT method as the earlier report: 24 requests through
two application instances, no expiry/release/payment during the measured burst.
Final ownership is asserted. The final full-suite run recorded:

| Workload | Success/conflict/error | Burst time | All-response p50/p95/p99 |
| --- | --- | --- | --- |
| Hot seat | 1 / 23 / 0 | 303.52 ms | 222.91 / 296.01 / 303.07 ms |
| Distinct seats | 24 / 0 / 0 | 121.13 ms | 91.88 / 120.77 / 120.92 ms |

Hot success latency was 181.70 ms (one sample); conflict p50/p95/p99 was
227.04/296.01/303.07 ms (23 samples). Finite-burst successful completion rates
were 3.29/s and 198.13/s. These repeat the reservation workloads after integrating
checkout; they do not measure sustained checkout throughput, worker capacity or
justify an optimization. No controlled warmup, repeated-trial confidence interval,
load-generator saturation analysis or resource/lock sampling accompanies this
small baseline. The observed variation between runs is not an improvement claim.

## Reproduction and evidence

Run .\mvnw.cmd verify -Dreservation.benchmark=true (Unix: ./mvnw). Normal CI
deliberately skips the opt-in baseline. Local verification used cached Maven
3.10.0 directly with JAVA_HOME set to JDK 25 and
-Dmaven.repo.local=.cache/repository, as in prior increments. The first sandboxed
compile could not read an existing cached dependency; compilation/testing outside
that restriction succeeded without changing dependencies.

Run docker compose config --quiet and docker compose --profile app up --build
--detach --wait, then ./.github/scripts/checkout-smoke.ps1 in PowerShell against
eligible synthetic demo inventory. The smoke permanently books its first two
demo seats. Its first local invocation sent a nested PowerShell array and got a
400 before creating a hold; correcting array assignment made the final smoke
pass. Independent Java HTTP tests cover the application request contracts.

Ignored .cache/checkout-verify-final.log, .cache/checkout-final-review.log and
.cache/checkout-compose.log preserve
raw results; target/surefire-reports and target/failsafe-reports contain XML.
CI now invokes the same container smoke, but it has not run on a hosted runner
for this uncommitted increment. No cloud or sustained capacity claim is made.
Pending payment age, recovery limits and operator action are described in the
[runbook](checkout-recovery.md); the [contract](checkout-scope.md) and
[ADR](../architecture/decisions/0005-checkout-payment-attempts.md) state semantics
and limitations. API-request keys, attempts and purchase history are unpruned.
