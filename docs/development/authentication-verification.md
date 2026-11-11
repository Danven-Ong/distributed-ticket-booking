# Local authentication verification

10 November 2026, Asia/Singapore. Java 25.0.5, Spring Boot 4.1.2,
Maven 3.10.0, PostgreSQL 18.6-alpine, Docker Desktop Linux containers.

| Check | Observed result |
| --- | --- |
| Final Maven verify | BUILD SUCCESS; 2 unit + 12 PostgreSQL integration tests; no failures/errors/skips |
| Authentication HTTP integration tests | 6 passed, including a second app instance sharing the same database |
| Default profile | No synthetic accounts; Secure/HttpOnly/SameSite=Lax session cookie |
| Session behavior | Login rotates ID, credentials erased, 1800-second idle timeout, stale CSRF rejected |
| Revocation/expiry | Logout rejects replayed cookies; expired rows rejected before cleanup |
| Catalog regression | All 5 catalog integration tests passed; public reads/errors preserved |
| Compose config | Exit 0 |
| Final image build/start | App and PostgreSQL healthy; existing data volume retained and migrated to V3 |
| Container smoke | Readiness UP; public catalog, login, current user, CSRF rejection, logout and subsequent 401 passed |
| Runtime user | UID 10001 |
| Diff whitespace | `git diff --check` passed |

The existing Windows wrapper failed with `Cannot index into a null array` while
inspecting the local Maven directory. Verification used the previously cached
Maven 3.10.0 distribution directly, with JAVA_HOME pointing at JDK 25 and
`-Dmaven.repo.local=.cache/repository`. Dependencies were first resolved online;
final Maven verification ran offline. The wrapper itself was not modified.
Docker Desktop was started and its CLI added only to the verification process PATH.

Ignored `.cache/auth-verify.log`, `.cache/auth-compose-final.log` and
`.cache/auth-smoke.ps1` retain local command evidence. Maven XML reports are under
`target/surefire-reports` and `target/failsafe-reports`. The README PowerShell API
sequence was exercised against the final running container. Synthetic session
cookies/tokens were not printed. The local demo stack is left running.

These are local results. Authentication CI has not run; no commit, push, PR,
cloud deployment or internet-facing security assessment has been performed.
Reservation ownership enforcement and user-scoped idempotency are future work.
