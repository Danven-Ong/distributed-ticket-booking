# Service structure and dependency direction

## Repository and build

All runnable applications live under services/booking, services/payment and
services/payment-simulator. Each has a standalone Spring Boot-parent POM,
Dockerfile, source tree, configuration and owned database migrations. No service
declares another service's JAR as a dependency. The root POM is only a Maven
aggregator: build provider and payment artifacts before booking's black-box tests
launch them. One root ./mvnw clean verify executes that order. Individual service
builds remain possible with ./mvnw -f services/<name>/pom.xml clean verify; booking's
full integration tests require the other executable artifacts to exist first.

Compose/build tooling, API/architecture documentation, operational scripts and
CI stay at repository scope. Target directories remain ignored. Each executable
is under services/<name>/target; booking's artifact is booking-service, payment's
is payment-service and the provider's is payment-simulator.

## Booking application

The Java base package remains com.danven.ticketbooking to preserve existing
catalog/authentication/reservation identities and behavior. This package belongs
only to the booking application. Its feature packages remain auth, catalog and
booking; integrations/payment explicitly identifies outbound payment integration.

```text
booking policy / repository
    -> booking-owned PaymentCommand and PaymentObservation records

integrations/payment/PaymentServiceClient
    -> those records, HTTP and JSON

integrations/payment/BookingPaymentRecovery
    -> CheckoutService + HTTP adapter
```

PaymentCommand describes already committed work. PaymentObservation describes a
financial fact received from another service. Both are simple Java records with
no adapter/Spring/HTTP dependencies. The HTTP adapter reads/writes the explicit
wire contract; booking policy and repository do not import adapter classes or
their nested DTOs. The coordination worker composes policy and transport while
keeping network I/O outside local transactions.

## Payment service

PaymentService contains business validation, financial transitions and transaction
boundaries. PaymentRepository contains bound SQL, row mapping and lock/lease
operations; it does not import PaymentService. The service calls the repository
inside explicit local transactions. Neither holds a connection/row lock across
provider HTTP.

PaymentView, PaymentWork and ProviderObservation are payment-owned snapshots.
The provider adapter lives under integrations/provider and depends on these
records, not on nested types in PaymentService. FinancialRecovery composes the
service and provider adapter. This removes the corresponding reverse DTO coupling
without adding a generic adapter framework or shared domain library.

Controllers remain thin HTTP boundaries, authentication remains service-specific,
and data/migrations remain private. Existing plain SQL and state constraints are
unchanged. The provider simulator stays small; it does not need booking's feature
packages or a duplicated service/repository hierarchy solely for symmetry.

## Boundaries and verification

### Java readability

Use four spaces for indentation, braces around control-flow bodies and one
statement per line. Keep methods separated by a blank line, and use blank lines
within longer methods to separate validation, replay handling and state changes.
Write each JavaDoc block tag (`@param`, `@return`, `@throws`) on its own line.
The repository's `.editorconfig` records the Java whitespace settings; use a
120-column target, leaving existing SQL/string literals intact where needed.
The current sources use google-java-format 1.37.0 with `--aosp`,
`--max-line-length=120` and `--skip-reflowing-long-strings`.

### Service boundaries

Cross-service communication is HTTP only. External UUID references have no foreign
database FKs. Booking stores durable commands/observations; payment owns financial
attempts/refunds; provider owns its ledger. This restructuring changes file/build
organization and local layering, not APIs, deadlines, retry policy or schemas.
No additional services, gateway, shared persistence package or workflow engine.

Booking's Failsafe configuration passes the repository root explicitly so fixture
JARs, migration SQL and ignored process logs resolve from any working directory.
CI collects reports from services/*/target. See
[refactor evidence](../development/service-structure-verification.md) and
[service behavior](../development/checkout-scope.md).
