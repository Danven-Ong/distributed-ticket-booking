# Authentication increment

## Contract

Username/password authentication uses Spring Security and PostgreSQL-backed
Spring Session JDBC. Accounts have a stable UUID, a unique case-sensitive username,
an adaptive password hash and an enabled flag. Usernames use lowercase ASCII letters,
digits and underscores, start with a letter and contain 3-64 characters. Account
creation is outside this API. The application never accepts a client-supplied owner
ID as proof of identity.

| Request | Result |
| --- | --- |
| GET `/api/v1/auth/csrf` | 200, `{headerName, token}`; may create an anonymous session |
| POST `/api/v1/auth/login` | Form-encoded `username` and `password`; 200 `{id, username}` and session cookie, or generic 401 |
| GET `/api/v1/auth/me` | 200 `{id, username}`, or 401 without a valid authenticated session |
| POST `/api/v1/auth/logout` | 204; invalidate current session and expire cookie |
| GET `/api/v1/events` and catalog subpaths | Public reads, preserving existing validation and errors |
| GET `/actuator/health` and health subpaths | Public probes without internal details |

POSTs require the CSRF header and matching session cookie. Missing/invalid CSRF
returns 403 before authentication; this includes login and logout. Fetch a fresh
CSRF token after login/logout. Login failures do not distinguish unknown usernames,
bad passwords or disabled accounts. Security failures return Problem Details JSON;
there is no HTML login UI or HTTP Basic authentication. Other routes require a
session; error dispatch remains allowed to preserve MVC Problem Details responses.

## Session lifecycle and deployment

The opaque `SESSION` cookie identifies database session state. Login rotates its
ID; credentials are erased from the authenticated principal before persistence.
Idle timeout is 30 minutes, renewed by session access. This is unrelated to future
reservation expiry. Logout affects the current session, not all browser sessions;
requests already authorized may finish. Expired sessions are rejected even if
their rows have not yet been removed by the periodic cleanup job.

Cookies are HttpOnly, SameSite=Lax and Secure by default. The opt-in `demo` profile
allows HTTP cookies for loopback development and seeds alice/bob with password
`demo-password`. Do not expose this profile publicly. Default startup creates no
accounts; production account provisioning is outside this increment. HTTPS,
credential-stuffing protection/rate limits, account recovery and deployment review
are required before an internet-facing release.

All replicas must use the same database, cookie configuration and compatible
principal classes. A session can survive an application restart while valid.
JDBC sessions add database work; database outage prevents session-backed access.
Shared sessions do not provide database high availability. Default Java session
serialization means incompatible principal changes can require session invalidation
during upgrades. Neither passwords, cookies nor CSRF tokens belong in logs.

Flyway V3 creates account/session tables in `auth`; automatic Spring Session schema
creation is disabled. Demo accounts are inserted by a profile-scoped startup runner
with independently salted bcrypt hashes through DelegatingPasswordEncoder. Existing
IDs, usernames and credentials are never overwritten on restart.

## Acceptance checks

- Real HTTP login success/failure, JSON errors and principal UUIDs.
- CSRF required for login/logout, session rotation and old-cookie rejection.
- Logout revocation and expiry before physical cleanup.
- Two browser identities remain distinct; stored passwords are adaptive hashes.
- Two app contexts over one PostgreSQL database share and revoke a session.
- Default profile has no demo accounts; catalog/health behavior remains intact.
- Full Maven verification, Compose validation and image startup/smoke checks.

Observed local outcomes are in [authentication verification](authentication-verification.md).

Registration, reset, OAuth, MFA, roles/admin APIs, reservation authorization,
user-scoped idempotency, payments and a frontend are outside this increment.
Future reservation commands must derive ownership from the authenticated UUID;
this PR establishes identity but does not implement booking access checks.
