# 0001: Runnable backend foundation

Date: 9 November 2026. Status: selected and locally verified.

## Context and decision

Establish repeatable builds, migrations and tests before seat allocation.
Use Java 25 (the installed JDK), Spring Boot 4.1.2, Maven Wrapper 3.10.0 and
PostgreSQL 18.6. Boot manages dependency versions. Dependencies cover Spring MVC,
JDBC, validation, Actuator, Flyway, PostgreSQL, JUnit and Testcontainers.

Java 21 was proposed in planning. Java 25 uses the existing LTS installation and
is supported by the selected Spring Boot release. Use explicit JDBC rather than
JPA so SQL and transaction boundaries remain visible. No Lombok is needed.

Keep catalog, booking, payment and notification in one deployable application.
Package descriptions express ownership; they do not enforce service isolation.
The migration creates module schemas only. One database principal owns these
schemas locally; production privilege separation is not established.

Maven `test` runs without Docker; `verify` also runs `*IT` with real PostgreSQL.
Missing Docker must fail integration checks rather than silently skip them.
Compose supports database-only development and an optional app profile. Mount
PostgreSQL 18 data at `/var/lib/postgresql`. Bind local ports to loopback, keep
credentials outside Git/images, and run the app image as a non-root user.

Readiness includes DB connectivity. Request IDs are bounded and sanitized before
entering log context. Only health/info is exposed. Authentication accompanies
protected business endpoints later, before deployment.

CI verifies tests and smoke-tests the stack, without publication or deployment.
Dependency updates are reviewed manually. Dependabot was removed by project
decision on 9 November 2026. Image tags are versioned
but mutable; deployment work must record immutable image digests.

## Deferred choices and consequences

No speculative microservices, controllers or infrastructure. Kafka, the payment
simulator, Redis, Spark, Terraform and Kubernetes arrive only when their feature
or experiment justifies them. Domain policies remain unapproved proposals.
This increment does not complete M0 or the M1 catalog slice.

## Verification

Use README commands. Local unit/integration tests, packaging, Compose validation,
container build and healthy startup passed on 9 November 2026. The packaged app
returned HTTP 200/UP and ran as UID 10001. GitHub CI execution is pending.

References: [Spring Boot requirements](https://docs.spring.io/spring-boot/system-requirements.html),
[PostgreSQL version policy](https://www.postgresql.org/support/versioning/).
