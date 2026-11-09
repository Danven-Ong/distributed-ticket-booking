# Local foundation verification

Date: 9 November 2026, Asia/Singapore. Local Windows/Docker Desktop Linux engine.
Java 25.0.5, Spring Boot 4.1.2, Maven 3.10.0, PostgreSQL 18.6-alpine.

| Check | Observed result |
| --- | --- |
| Maven unit tests | 2 passed, no failures/skips |
| Maven `verify` | BUILD SUCCESS; 1 PostgreSQL integration test passed |
| Executable package | Spring Boot JAR produced |
| Compose config | Exit 0 |
| Compose image build/start with `--wait` | Exit 0, both services healthy |
| Container HTTP readiness | HTTP 200, UP, request ID response header |
| App runtime `id -u` | 10001 |
| Git ignore checks | `.env`, `.cache`, `target` ignored |

An initial integration attempt failed while Docker's engine was stopped. Starting
installed Docker Desktop resolved the failure without skipping the test.

Commands are in the README. Raw local output is retained in ignored
`.cache/verify.log` and `.cache/compose.log`; Maven XML reports are in ignored
`target/surefire-reports` and `target/failsafe-reports`. Verification was run before the initial commit; GitHub workflow execution remains
pending. No load,
booking concurrency, recovery, cloud or production claims are established.
