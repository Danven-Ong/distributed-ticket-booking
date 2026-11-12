# Separate payment-service verification

12 November 2026, Asia/Singapore. Uncommitted feat/checkout based on bdfceb7.
Booking/payment/provider topology is implemented locally. No checkout commit,
push, PR, hosted service CI, merge or cloud action is claimed. Previously edited
reservation/CI outcome documentation was preserved.
This dated report covers the first service split. All three applications now live
under services/; [the structure refactor report](service-structure-verification.md)
records the subsequent layout and layering checks. Current booking test reports
are under services/booking/target; earlier root-target paths below are historical.

## Executed results

| Check | Observed outcome |
| --- | --- |
| Standalone service builds | Payment and provider Maven package both BUILD SUCCESS; distinct executable JARs with no booking implementation dependency |
| Full root Maven clean verify, reservation.benchmark=true | BUILD SUCCESS at 14:45:19 Singapore time; 2 unit + 41 PostgreSQL integration tests, zero failures/errors/skips |
| Service boundary suite | 14 CheckoutIT tests, 69.73 seconds; two booking contexts/pools, two separately launched payment JVMs, provider JVM, three PostgreSQL databases with different credentials |
| Artifact ownership | Clean builds of all three projects passed; booking classpath/JAR excludes payment/provider implementations and obsolete workers; service JARs exclude booking implementation |
| Forward migration suite | One CheckoutUpgradeIT test; applied V5 fixture, export/import preserving IDs, refusal without import marker, V6 success with verification marker and preserved booking/price/account |
| Request concurrency | Eight mixed-key booking creations and retry requests converge; eight direct payment requests across payment replicas yield one successor |
| Sequential attempts | Two confirmed declines then success, same checkout/hold and saved amount/deadline; old-key/predecessor replay returns its original successor |
| Lost handoff response | Proxy allows payment acceptance then stalls beyond booking's two-second timeout; booking remains HANDOFF with unknown payment ID, blocks new attempts, releases hold without waiting on HTTP, reconciles one payment/refund |
| Provider uncertainty | Accepted submission response suppressed; pending provider result blocks new attempts; independently restart provider, payment and booking and recover the same ID |
| Compensation | Delayed success after expiry/replacement plus lost refund response reaches REFUNDED; two replacement seat pointers survive; one full-refund record |
| No speculative refunds | After booking commits confirmation and restarts, old phase age/payment polling does not create a refund; payment remains SUCCEEDED |
| Authentication/isolation | Customer-cookie-only payment request rejected; provider request without token rejected; payment DB credentials fail against booking DB; foreign domain tables absent from each store |
| Binding/immutability | Changed command purchase rejected; trigger rejects DECLINED -> SUCCEEDED; stale observations/old requests cannot overwrite a successor |
| Recovery | Temporary payment outage preserves catalog/hold/checkout and booking startup; provider outage leaves payment available/pending; restoring each dependency recovers automatically; both exhausted states resume existing identities |
| Inventory races | Five release-versus-duplicate-booking-worker cohorts preserve one booking or compensation outcome; confirmation delayed beyond hold expiry by a PostgreSQL inventory lock refunds rather than books |
| Compose | Six services built/started healthy, with own payment/provider images and retained database volumes |
| Existing local data | Exported one SUCCEEDED legacy payment and one confirmed checkout; verified provider binding, imported under payment ownership, marked cutover and applied booking V5 -> V6 without changing previous migration history |
| Post-cutover API | Original checkout still CONFIRMED with original payment ID; booking.payment_attempt absent; no booked-seat/current-pointer invariant violations |
| Container smoke | New two-seat checkout through scheduled booking/payment workers and provider; stable replay, saved server amount, original deadline and confirmed booking |
| Runtime | Booking, payment and provider each run UID 10001; booking schema version 6, payment and provider have private V1 histories |

The final full suite has ApplicationIT 1, AuthenticationIT 6, CatalogIT 5,
CheckoutIT 14, CheckoutUpgradeIT 1 and ReservationIT 14 integration tests. Normal
CI intentionally skips the opt-in reservation baseline. Hosted service CI has
not run for these uncommitted files. The service-module builds themselves have
no separate unit-test count; their business behavior is exercised through the
root black-box process/API integration suite.

## Failure discovered and corrected

The first service-boundary run passed 12 tests and failed the definitive deadline
rejection case: Spring handled the ResponseStatusException subtype as a generic
409, omitting the machine-readable rejection code. A dedicated domain exception
and explicit HTTP handler now distinguish unaccepted expired work from uncertain
transport failures. The subsequent targeted 13-service/1-upgrade run and final
full suite passed. Uncertainty was preserved rather than incorrectly marking
an unknown payment declined.

Final artifact inspection also found deleted earlier-topology classes retained
by the local incremental Maven output. Clean builds removed them; the full suite
then passed with explicit classpath-absence assertions and inspection of all three
JARs. CI and reproduction commands use clean verify. The container images had
already built from fresh source directories and did not use that local output.

## Repeated reservation baseline

Same bounded 24-request/two-instance cohorts as earlier reports, successful
ownership asserted after each workload; no expiry/release/payment during the burst.

| Workload | Success/conflict/error | Burst wall time | All-response p50/p95/p99 |
| --- | --- | --- | --- |
| Hot seat | 1 / 23 / 0 | 205.74 ms | 152.99 / 200.13 / 203.73 ms |
| Distinct seats | 24 / 0 / 0 | 246.14 ms | 214.64 / 237.24 / 241.48 ms |

Hot success latency 131.42 ms (one sample); conflicts p50/p95/p99
158.04/200.13/203.73 ms (23 samples). Finite-burst successful completion rates
4.86/s and 97.51/s. These are reservation regression observations after the service
split, not sustained checkout/payment throughput or proof of optimization. No
controlled warmup/repeated-trial confidence interval/resource saturation study.
Independent process/database failures are tested; host/network-partition/database
failover, production TLS/IAM and cloud capacity are not established.

## Reproduction and operational state

Clean-build services/payment-simulator and services/payment using their standalone
POMs before root clean verify. All use the root Maven wrapper; see README. The local Windows
cache workaround remains JAVA_HOME=JDK 25, cached Maven 3.10.0 directly and
-Dmaven.repo.local=.cache/repository outside the sandbox's existing-JAR read
restriction. No dependency upgrade or wrapper replacement was needed.

Ignored .cache/payment-service-clean-full.log, payment-service-full.log, payment-service-it-final.log,
payment-services-compose.log and payment-cutover-compose.log retain raw results.
Service fixture process logs live in .cache/service-tests; Maven XML reports are
under target. Existing local Docker was stopped after host sleep and restarted.
The old booking worker was stopped before export, verified import completed before
V6, and no volumes/checksums were reset. The ignored legacy export is retained.
The local six-container stack remains running. The original first two demo seats
remain booked; the new smoke used -SeatOffset 2 and booked seats 3/4. The first
four synthetic seats are now booked. No customer cancellation was introduced.

See [contract](checkout-scope.md), [recovery/cutover runbook](checkout-recovery.md)
and [ADR 0006](../architecture/decisions/0006-separate-payment-service.md).
