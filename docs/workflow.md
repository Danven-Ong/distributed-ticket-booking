# Workflow

The same background workers handle checkout payments and refunds.

```mermaid
flowchart LR
    Customer[Customer] -->|Check out or cancel| Booking["Booking service<br/>Inventory and booking worker"]
    Booking <-->|Payment / refund requests and status| Payment["Payment service<br/>Financial recovery worker"]
    Payment <-->|Charge / refund and status| Provider[Provider simulator]
    Booking -->|Booking and refund progress| Customer
```

## Checkout and payment

| Step | What happens |
| --- | --- |
| Reserve | A customer holds 1–6 seats together for up to five minutes, capped at event start. Availability is advisory; the hold transaction decides ownership. |
| Check out | Booking saves the purchase prices and queues payment work without extending the hold. |
| Pay | Booking's worker contacts payment; payment's worker processes the charge through the provider simulator. |
| Confirm or refund | Booking confirms only if every seat is still held before the deadline. Otherwise, a successful payment triggers a full refund. |

## Cancellation and refunds

| Step | What happens |
| --- | --- |
| Cancel | Before event start, the owner can cancel the whole booking for a full refund. |
| Release | Booking saves cancellation, releases all seats and queues the refund in one transaction. The seats can be sold again immediately. |
| Refund | The existing booking and payment workers complete the refund asynchronously. Cancellation stays final while the refund is pending. |
| Retain history | The original purchase keeps its seats and saved prices, alongside cancellation and refund progress. |

## Recovery

Workers periodically check their databases for saved work. Transactions commit
before calls to other services, keeping inventory locks short. Retries reuse the
same operation identities, and status checks recover lost responses or restarts.
Stale results cannot overwrite newer work or release another customer's seats.

Booking decisions, worker progress and payment results are tracked separately.
A cancelled booking stays `CANCELLED` while its refund moves from `PENDING` to
`REFUNDED`. Exhausted recovery is flagged for operator attention; it never appears
as a completed refund.

Customers can view only their own purchase history. Prices stay fixed; event
details and seat labels reflect the current catalog. See the [API](api.md) for
contracts and the [README](../README.md#architecture) for architecture.
