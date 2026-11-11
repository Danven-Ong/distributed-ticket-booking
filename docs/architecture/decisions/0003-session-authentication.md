# 0003: Database-backed session authentication

Status: selected for authentication increment, 10 November 2026.

## Context and decision

Reservations need a trusted, stable owner before they can enforce ownership and
principal-scoped idempotency. Use Spring Security's standard form login filter with
JSON handlers, JDBC account lookup and Spring Session JDBC over existing PostgreSQL.
Use the dependency versions managed by Spring Boot 4.1.2. Keep login/logout in the
filter chain so the framework applies session fixation protection and saves the
security context; controllers expose only CSRF bootstrap and current identity.

Use DelegatingPasswordEncoder's bcrypt default, with an algorithm prefix for later
hash upgrades. An immutable UUID is the ownership identity; username is an exact
login identifier. Password hashes never appear in API responses, and credential
erasure removes them from authenticated session principals. Keep CSRF protection
enabled for cookie authentication. Flyway owns all schema creation.

## Alternatives and consequences

In-memory sessions are simpler but fail across replicas and disappear on restart.
JWT bearer tokens introduce refresh/revocation contracts without a current need.
Redis would add another stateful component; PostgreSQL is already required.
An external identity provider is a future option if federation or account lifecycle
requirements justify it.

Shared sessions allow requests to reach either replica without sticky routing.
They add database traffic and dependency availability requirements. Default JDBC
session serialization requires compatible principal classes during rolling updates.
Current-session logout cannot undo work that has already been authorized.

## Verification and revision triggers

See [authentication scope](../../development/authentication-scope.md) for HTTP,
PostgreSQL, expiry and multi-instance checks. Reconsider storage if measured session
traffic competes materially with booking transactions. Reconsider identity ownership
if OAuth/federation, mobile clients or production account management becomes necessary.
