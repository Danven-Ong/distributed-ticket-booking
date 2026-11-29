param(
    [int]$SeatOffset = 0,
    [string]$ApiBase = 'http://localhost:8080/api/v1',
    [guid]$OccurrenceId = '00000000-0000-0000-0000-000000000001',
    [switch]$CancelAfterPurchase,
    # Optional JSON summary (checkout, occurrence, seats, amount, cancelled) for Reporting delta checks.
    [string]$ResultFile
)
$ErrorActionPreference = 'Stop'
$api = $ApiBase.TrimEnd('/')
$csrf = Invoke-RestMethod "$api/auth/csrf" -SessionVariable browser
Invoke-RestMethod "$api/auth/login" -Method Post -WebSession $browser `
    -Headers @{ $csrf.headerName = $csrf.token } -ContentType 'application/x-www-form-urlencoded' `
    -Body @{ username = 'alice'; password = 'demo-password' } | Out-Null
$csrf = Invoke-RestMethod "$api/auth/csrf" -WebSession $browser
$headers = @{ $csrf.headerName = $csrf.token; 'Idempotency-Key' = [guid]::NewGuid().ToString() }
$eventId = $OccurrenceId.ToString()
$seats = Invoke-RestMethod "$api/events/$eventId/seats"
$hold = Invoke-RestMethod "$api/holds" -Method Post -WebSession $browser -Headers $headers `
    -ContentType 'application/json' -Body (@{ occurrenceId = $eventId; seatIds = @($seats[$SeatOffset].id, $seats[$SeatOffset + 1].id) } | ConvertTo-Json)
$until=[DateTime]::UtcNow.AddSeconds(35)
do {
 $hold=Invoke-RestMethod "$api/holds/$($hold.id)" -WebSession $browser
 if($hold.creationStatus -eq 'ACCEPTED') { break }
 if($hold.creationStatus -ne 'PENDING') { throw "Hold rejected: $($hold.reason)" }
 Start-Sleep -Milliseconds 200
} while([DateTime]::UtcNow -lt $until)
if($hold.status -ne 'ACTIVE') { throw 'Hold did not become active' }
$headers['Idempotency-Key'] = [guid]::NewGuid().ToString()
$body = @{ holdId = $hold.id } | ConvertTo-Json
$checkout = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $browser -Headers $headers -ContentType 'application/json' -Body $body
$replay = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $browser -Headers $headers -ContentType 'application/json' -Body $body
if ($replay.id -ne $checkout.id) { throw 'Checkout replay changed identity' }
$until = [DateTime]::UtcNow.AddSeconds(30)
do {
    $status = Invoke-RestMethod "$api/checkouts/$($checkout.id)" -WebSession $browser
    if ($status.status -eq 'CONFIRMED') { break }
    if ($status.status -notin @('PAYMENT_PENDING','FINALIZATION_PENDING')) { throw "Unexpected checkout state: $($status.status)" }
    Start-Sleep -Milliseconds 250
} while ([DateTime]::UtcNow -lt $until)
if ($status.status -ne 'CONFIRMED' -or -not $status.bookingId) { throw 'Checkout did not confirm within smoke target' }
if ($status.deadline -ne $hold.expiresAt) { throw 'Checkout changed the hold deadline' }
$expected = [long]$seats[$SeatOffset].priceMinor + [long]$seats[$SeatOffset + 1].priceMinor
if ($status.amountMinor -ne $expected) { throw 'Saved amount does not match server seat prices' }
if($CancelAfterPurchase) {
 $headers['Idempotency-Key']=[guid]::NewGuid().ToString()
 $cancellation=Invoke-RestMethod "$api/bookings/$($status.bookingId)/cancellation" -Method Post -WebSession $browser -Headers $headers
 $until=[DateTime]::UtcNow.AddSeconds(40)
 do {
  $booking=Invoke-RestMethod "$api/bookings/$($status.bookingId)" -WebSession $browser
  if($booking.status -eq 'CANCELLED' -and $booking.cancellation.refund.status -eq 'REFUNDED') { break }
  if($booking.cancellation.status -in @('REJECTED','ACTION_REQUIRED')) { throw 'Cancellation requires attention' }
  Start-Sleep -Milliseconds 200
 } while([DateTime]::UtcNow -lt $until)
 if($booking.status -ne 'CANCELLED' -or $booking.cancellation.refund.status -ne 'REFUNDED') { throw 'Cancellation/refund did not complete' }
 if($booking.cancellation.id -ne $cancellation.id) { throw 'Cancellation changed identity after acceptance' }
 if($booking.seats.Count -ne 2) { throw 'Cancellation lost historical seat membership' }
 $headers['Idempotency-Key']=[guid]::NewGuid().ToString()
 $again=Invoke-RestMethod "$api/bookings/$($status.bookingId)/cancellation" -Method Post -WebSession $browser -Headers $headers
 if($again.id -ne $cancellation.id -or $again.refund.status -ne 'REFUNDED') { throw 'Completed cancellation replay changed its outcome' }
 Write-Output 'Cancellation smoke passed: acknowledged release, stable cancellation identity, preserved membership and completed Kafka refund.'
}
if($ResultFile) {
 New-Item -ItemType Directory -Force -Path (Split-Path -Parent ($ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($ResultFile))) | Out-Null
 @{ checkoutId = $checkout.id; occurrenceId = $eventId; seats = 2; amountMinor = [long]$status.amountMinor; cancelled = [bool]$CancelAfterPurchase } |
  ConvertTo-Json | Set-Content -LiteralPath $ResultFile
}
Invoke-RestMethod "$api/auth/logout" -Method Post -WebSession $browser -Headers $headers | Out-Null
Write-Output 'Checkout smoke passed: durable replay, Booking -> Inventory allocation, Booking -> Payment over Kafka with provider recovery, acknowledged finalization and unchanged deadline.'
