# Service structure and layering verification

12 November 2026, Asia/Singapore. Local uncommitted feat/checkout, based on
bdfceb7. The three-service behavior is retained while repository layout and
internal dependency direction are improved. No commit/push/PR, hosted CI, merge
or cloud action was performed.

## Changes verified

All applications have parallel service roots: services/booking, services/payment
and services/payment-simulator, each with its own POM, Dockerfile and src tree.
The root POM has packaging=pom and aggregates builds only. Booking's executable
is now booking-service-0.0.1-SNAPSHOT.jar. CI and Docker paths match the layout.

Booking's outbound adapter/worker moved from the ambiguous payment package to
integrations/payment. Booking policy and repository now consume their own pure
PaymentCommand/PaymentObservation records, not an HTTP client's nested DTOs.
PaymentService delegates all SQL/row mapping to PaymentRepository. Payment-owned
PaymentView/PaymentWork/ProviderObservation records also remove reverse coupling
to its provider adapter, now under integrations/provider. The checkout response
status mapping uses named conditional logic instead of a nested ternary chain.
No generic framework, shared service domain library, API or schema change.

## Results

| Check | Outcome |
| --- | --- |
| One root offline Maven clean verify, reservation.benchmark=true | BUILD SUCCESS, 20:31:06 Singapore time; all four reactor entries successful, three service JARs built |
| Unit and PostgreSQL integration suite | 2 unit + 41 integration tests, zero failures/errors/skips |
| Service/upgrade coverage retained | 14 black-box service tests and 1 guarded V5 cutover test; other catalog/auth/reservation regression suites unchanged |
| Independent builds | Every service POM retains its own Spring Boot parent and dependencies; no service-JAR dependency on another application |
| Artifact inspection | Booking JAR excludes payment/provider implementations and old ambiguous payment package; service JARs exclude booking implementation |
| Layering inspection | Booking policy/records have no integration imports; PaymentService contains no JdbcClient/SQL; PaymentRepository has no service/adapter dependency |
| Compose | Configuration, three Docker builds and six-container healthy startup passed using service-local Dockerfiles |
| Existing-data container regression | Original checkout/payment/booking IDs unchanged; confirmed checkout POST replay, payment API SUCCEEDED, fresh two-seat hold/release and logout passed |
| Runtime/data | All three JVM containers UID 10001; retained volumes/migration histories; no new payment/booking created by this refactor smoke |

The first reactor attempt compiled successfully but failed database fixture startup
because Docker Desktop was stopped. Restarting the existing engine and rerunning
passed the complete suite; no application change was made to hide/skip that failure.
Booking tests receive repository.root from Failsafe so standalone service JARs,
owned migration SQL and ignored process logs resolve correctly from the new module.

## Repeated reservation baseline

Same 24-request, two-instance finite cohorts and post-run ownership assertions:

| Workload | Success/conflict/error | Burst wall time | All-response p50/p95/p99 |
| --- | --- | --- | --- |
| Hot seat | 1 / 23 / 0 | 180.88 ms | 125.63 / 175.67 / 178.01 ms |
| Distinct seats | 24 / 0 / 0 | 110.82 ms | 87.42 / 109.37 / 110.68 ms |

Hot success 97.41 ms (one sample); conflict p50/p95/p99
130.06/175.67/178.01 ms (23 samples). Finite-burst successful completion rates
5.53/s and 216.57/s. These bounded reservation regressions do not measure sustained
checkout capacity or establish a performance improvement. Sample size, warmup,
resource-sampling and confidence limitations from earlier reports remain.

## Reproduce and evidence

From repository root, ./mvnw clean verify; enable -Dreservation.benchmark=true
for the recorded baseline. Windows uses .\mvnw.cmd. The existing local Maven
cache/JDK setup was used outside the sandbox's cached-JAR read restriction.
Reports now live under services/booking/target/surefire-reports and
services/booking/target/failsafe-reports. Ignored raw output:
.cache/service-structure-verify-final.log and .cache/service-structure-compose.log.
Earlier reports retain their original observed paths/topology as dated evidence.

The local six-container stack remains running. First four synthetic demo seats
remain booked from prior verification; seats 5/6 were held and released during
this regression smoke. No database reset or migration checksum edit was needed.
See [structure guide](../architecture/service-structure.md) and
[checkout contract](checkout-scope.md).
