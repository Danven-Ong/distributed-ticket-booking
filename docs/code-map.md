# Code map

Each service has its own build, Dockerfile, configuration and migrations.

| Location | Responsibility |
| --- | --- |
| [services/booking](../services/booking) | Customer API, sessions, inventory and bookings |
| ↳ [auth](../services/booking/src/main/java/com/danven/ticketbooking/auth) | Login, CSRF and account identity |
| ↳ [catalog](../services/booking/src/main/java/com/danven/ticketbooking/catalog) | Events and seat definitions |
| ↳ [booking](../services/booking/src/main/java/com/danven/ticketbooking/booking) | Live availability, holds, checkout, confirmation, cancellation and history |
| ↳ [integrations/payment](../services/booking/src/main/java/com/danven/ticketbooking/integrations/payment) | Payment HTTP client and recovery worker |
| [services/payment](../services/payment) | Financial attempts, provider integration and refunds |
| [services/payment-simulator](../services/payment-simulator) | Simulated provider and payment ledger |
| `services/*/src/main/resources/` | Service configuration and database migrations |
| [Booking tests](../services/booking/src/test/java/com/danven/ticketbooking) | Integration tests and service process fixtures |
| [compose.yml](../compose.yml), [.env.example](../.env.example) | Local stack and settings |
| [CI workflow](../.github/workflows/ci.yml), [checkout smoke](../.github/scripts/checkout-smoke.ps1) | Automated verification |
