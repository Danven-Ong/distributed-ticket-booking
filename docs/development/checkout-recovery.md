# Checkout/payment recovery and V5 cutover

## Inspect the owning service

Customer checkout GET exposes original terms and paymentRequest containing the
durable booking request ID, financial payment ID, observation time/version, phase
and attention. Inspect payment through authenticated GET
/internal/v1/payments/{paymentId}. Provider lookup uses a different credential.
Use credentials from the environment; never copy tokens into logs or source.

Booking-owned database:

```sql
SELECT id,checkout_id,payment_id,phase,observed_status,observed_version,
       clock_timestamp()-phase_started_at AS age,action_required,last_error
FROM booking.payment_request WHERE phase<>'DONE' ORDER BY phase_started_at;
```

Payment-owned database:

```sql
SELECT id,checkout_id,status,version,action_required,
       clock_timestamp()-phase_started_at AS age,poll_count,last_error
FROM payment.attempt WHERE status IN ('PENDING','REFUND_PENDING')
ORDER BY phase_started_at;
```

The queries are separate operator sessions using each database's own credentials.
Running services never receive foreign database credentials. Correlate checkout,
request, payment and refund IDs. A timeout does not authorize a new payment or
refund. Payment success with no reachable booking response must not autonomously
refund: confirmation may already have committed.

## Resume existing operations

Fix reachability/configuration or binding problems first. For an inspected flagged
financial operation, replace the example UUID in the PAYMENT database:

```sql
UPDATE payment.attempt
SET action_required=FALSE,version=version+1,last_error=NULL,poll_count=0,
    phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp()
WHERE id='00000000-0000-0000-0000-000000000000'
  AND action_required AND status IN ('PENDING','REFUND_PENDING');
```

If booking coordination is also flagged, resume its existing request in BOOKING:

```sql
UPDATE booking.payment_request
SET action_required=FALSE,last_error=NULL,poll_count=0,
    phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp()
WHERE id='00000000-0000-0000-0000-000000000000'
  AND action_required AND phase<>'DONE';
```

This retains command/payment IDs and the original hold deadline. Booking then
confirms eligible inventory or persists irreversible REFUND_REQUIRED and sends
the same refund command on retries. Payment owns provider refund recovery.
Verify terminal outcomes, one booking/full refund and untouched replacement
inventory. Permanent failures return to ACTION_REQUIRED after the new budget.

## Preserve an existing V5 installation

Fresh installations migrate V1-V6 directly. For a V5 database containing the old
financial table, stop the old booking worker before deployment. Export terminal
legacy payment facts from its owner while preserving current payment identity:

```powershell
docker compose stop app
$query = @'
SELECT COALESCE(json_agg(x),'[]'::json) FROM (
  SELECT c.id checkout_id,c.amount_minor,c.currency,c.deadline,
         c.current_attempt_id current_payment_id,a.id payment_id,
         a.previous_attempt_id,a.status,a.created_at
  FROM booking.checkout c JOIN booking.payment_attempt a ON a.checkout_id=c.id
  ORDER BY a.created_at
) x;
'@
$query | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At' |
    Set-Content .cache/legacy-payments.json
# Stop on an export error; retain this ignored backup through cutover verification.
docker compose --profile app up --build --detach --wait payment simulator
./scripts/import-legacy-payments.ps1
# Only after successful provider/import verification:
docker compose --profile app up --build --detach --wait app
```

Configure PAYMENT_DB_PASSWORD and BOOKING_PAYMENT_TOKEN in .env first; retain the
existing provider token/database password for the existing provider volume.
The import script verifies provider ID/amount/currency/outcome, imports financial
records into payment and marks each verified legacy ID in booking. It is
idempotent and refuses unresolved old payments. Resolve those using the old
implementation before cutover. V6 aborts rather than dropping legacy records if
markers are missing or financial work remains unresolved. It then preserves
checkout/request mappings, prices, accounts, holds and permanent bookings, removes
foreign financial FKs and drops only the transferred legacy financial table/markers.
Do not edit applied migration checksums or reset volumes to avoid this procedure.

## Verification

Run root ./mvnw clean verify: the reactor clean-builds provider and payment before
booking's black-box tests. CheckoutIT
launches real independently packaged JVMs and three isolated databases. The
UpgradeIT verifies V5 export/import, refusal without markers and the forward V6
upgrade. The container smoke script books two synthetic seats; use -SeatOffset 2
to use seats 3/4 in an existing demo whose first two seats are booked. It is a
test helper, not a customer cancellation mechanism. Do not reset retained data
merely to rerun smoke. See [actual results](payment-service-verification.md).
