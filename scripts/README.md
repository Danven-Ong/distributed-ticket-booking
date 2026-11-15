# Operations

Recovery and upgrade procedures for existing installations. Run commands from the
repository root. For a fresh demo, use the [quick start](../README.md#quick-start).

## Inspect and resume recovery

Inspect checkout GET and authenticated payment GET to identify the checkout,
request, payment and refund IDs. Fix connectivity/configuration or binding errors first.
Run each query in its owning database with that owner's credentials.

Booking database:

```sql
SELECT id,checkout_id,payment_id,phase,observed_status,observed_version,
       clock_timestamp()-phase_started_at AS age,action_required,last_error
FROM booking.payment_request WHERE phase<>'DONE' ORDER BY phase_started_at;
```

Payment database:

```sql
SELECT id,checkout_id,status,version,action_required,
       clock_timestamp()-phase_started_at AS age,poll_count,last_error
FROM payment.attempt WHERE status IN ('PENDING','REFUND_PENDING')
ORDER BY phase_started_at;
```

For inspected, flagged financial work, substitute the **payment ID** below in payment:

```sql
UPDATE payment.attempt
SET action_required=FALSE,version=version+1,last_error=NULL,poll_count=0,
    phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp()
WHERE id='00000000-0000-0000-0000-000000000000'
  AND action_required AND status IN ('PENDING','REFUND_PENDING');
```

If booking coordination is also flagged, resume its **request ID** in booking:

```sql
UPDATE booking.payment_request
SET action_required=FALSE,generation=generation+1,last_error=NULL,poll_count=0,
    phase_started_at=clock_timestamp(),next_poll_at=clock_timestamp()
WHERE id='00000000-0000-0000-0000-000000000000'
  AND action_required AND phase<>'DONE';
```

Resume keeps the same IDs and deadline; generation/version increments fence old
in-flight observations. For a cancelled purchase, verify `CANCELLED` and a confirmed
full refund, with its original price/history and replacement inventory untouched.
Cancellation retries never clear attention flags or restart recovery budgets.
Persistent failures return to operator attention. Never refund merely because booking is unreachable; it may have confirmed.

## Safe upgrades

Add forward Flyway migrations; keep applied files unchanged. Back up data and
preserve volumes. Session principal changes may require invalidating old sessions.
Fresh databases migrate through V8. Existing V5 installations need the legacy
procedure below before starting booking.

### V8 cancellation upgrade

V8 preserves existing purchases/prices, adds cancellation and retry records, and
removes historical occurrence/seat uniqueness so resale can be confirmed. Inventory
still has one row per occurrence/seat and retains its booking-membership foreign key.
Deploy the updated payment build for its stale-result checks. Stop all old booking
instances/workers before applying V8 and starting the new booking build;
old code cannot interpret cancellation or fence reopened refund work. Do not run
mixed versions or roll back to pre-V8 code after cancellations. Back up and retain
volumes; no payment/provider schema change or data reset is required.

### Legacy V5 cutover

For an existing V5 installation containing `booking.payment_attempt`, stop the **old booking worker** before
deployment. Keep it stopped until verification/import succeeds. Configure
`PAYMENT_DB_PASSWORD` and `BOOKING_PAYMENT_TOKEN` first; preserve the existing
provider token/database password and all retained volumes.

Export from the booking owner, checking native command exit codes explicitly:

```powershell
$ErrorActionPreference = 'Stop'
docker compose stop app
if ($LASTEXITCODE -ne 0) { throw 'Stop failed; do not continue' }
New-Item -ItemType Directory -Path .cache -Force | Out-Null
$query = @'
SELECT COALESCE(json_agg(x),'[]'::json) FROM (
  SELECT c.id checkout_id,c.amount_minor,c.currency,c.deadline,
         c.current_attempt_id current_payment_id,a.id payment_id,
         a.previous_attempt_id,a.status,a.created_at
  FROM booking.checkout c JOIN booking.payment_attempt a ON a.checkout_id=c.id
  ORDER BY a.created_at
) x;
'@
$legacy = $query | docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At'
if ($LASTEXITCODE -ne 0) { throw 'Export failed; do not continue' }
$legacy | Set-Content .cache/legacy-payments.json -Encoding utf8
docker compose --profile app up --build --detach --wait payment simulator
if ($LASTEXITCODE -ne 0) { throw 'Payment/provider startup failed; do not continue' }
./scripts/import-legacy-payments.ps1
# Continue only after the helper reports successful verification/import:
docker compose --profile app up --build --detach --wait app
if ($LASTEXITCODE -ne 0) { throw 'Booking startup failed; inspect migration logs' }
```

The [import helper](import-legacy-payments.ps1) checks provider identity,
amount, currency and outcome, imports terminal payments and records verification
markers. Resolve pending legacy payments with the old implementation first.
If any step fails, keep booking stopped and retain the export backup.

V6 refuses missing markers or unresolved work before transferring financial ownership.
It preserves accounts, holds, prices, bookings and payment IDs. V7 adds the history
index. Verify the original records through their APIs after startup.
`CheckoutUpgradeIT` tests the guarded V5 cutover and populated V7-to-V8 upgrade.
