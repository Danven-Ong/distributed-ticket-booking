# Foundation increment

## Objective and scope

Provide repeatable Java/PostgreSQL development and verification. Includes package
ownership, Maven wrapper, JDBC/validation/health dependencies, Flyway schemas,
Compose, a non-root Docker image, request IDs, unit/integration tests and CI.

Excludes domain tables and APIs, booking policy decisions, identity, checkout,
Kafka, frontend, cloud infrastructure, publication and deployments.

## Completion checks

1. Unit tests pass without Docker.
2. `verify` migrates isolated PostgreSQL and checks actual HTTP readiness.
3. A fresh Compose stack builds and reaches healthy status.
4. Runtime credentials and generated caches remain outside Git and image context.
5. GitHub CI runs these checks without publication permissions.

Local checks 1-4 passed on 9 November 2026; GitHub CI execution is pending. Foundation
configuration does not complete the booking domain review or catalog slice.
