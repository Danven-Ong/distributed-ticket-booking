# Workflow

## Booking flow

Customers can read public seat availability before selecting seats. One database
snapshot reports available, held and booked seats, treating expired/released holds
as available. This is advisory: another customer may claim a seat before the hold
request, which then returns 409. The read takes no inventory row locks and does
not reserve seats or expose customer identities.

1. **Hold seats.** A customer reserves 1–6 seats together for up to five minutes,
   capped at event start. PostgreSQL prevents competing customers from claiming
   the same seats; either the whole selection succeeds or none of it does.
2. **Check out.** Booking saves the prices and creates a payment request.
   The hold deadline stays unchanged.
3. **Process payment.** The payment service contacts the provider simulator.
   Booking checks the result without keeping inventory locked during network calls.
4. **Confirm or refund.** Successful payment confirms the booking only if the
   customer still holds every seat before expiry. Otherwise, booking requests a
   full refund. Confirmed seats remain booked after the original hold expires.

## Retries and recovery

- Repeating a request with the same idempotency key does not create a duplicate booking or payment.
- A confirmed decline allows another payment attempt while the hold is active.
  A timeout leaves the outcome unknown and blocks a new attempt.
- Saved work resumes after service outages or restarts using the same operation IDs.
  Delayed results cannot overwrite newer work or take another customer's seats.
- Recovery that exhausts its retry budget is flagged for operator attention.
  See the [recovery instructions](../scripts/README.md#inspect-and-resume-recovery).

## Booking history

Customers can view only their own confirmed bookings. Purchase prices stay fixed;
seat labels and event details reflect the current catalog. History is paginated,
with the newest confirmations first.

See the [API](api.md) for endpoints and the [README](../README.md#architecture) for architecture.
