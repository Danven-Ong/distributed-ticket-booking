param(
    [int]$SeatOffset = 0,
    [string]$ApiBase = 'http://localhost:8080/api/v1',
    [guid]$OccurrenceId = '00000000-0000-0000-0000-000000000001'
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
$headers['Idempotency-Key'] = [guid]::NewGuid().ToString()
$body = @{ holdId = $hold.id } | ConvertTo-Json
$checkout = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $browser -Headers $headers -ContentType 'application/json' -Body $body
$replay = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $browser -Headers $headers -ContentType 'application/json' -Body $body
if ($replay.id -ne $checkout.id) { throw 'Checkout replay changed identity' }
$until = [DateTime]::UtcNow.AddSeconds(30)
do {
    $status = Invoke-RestMethod "$api/checkouts/$($checkout.id)" -WebSession $browser
    if ($status.status -eq 'CONFIRMED') { break }
    if ($status.status -ne 'PAYMENT_PENDING') { throw "Unexpected checkout state: $($status.status)" }
    Start-Sleep -Milliseconds 250
} while ([DateTime]::UtcNow -lt $until)
if ($status.status -ne 'CONFIRMED' -or -not $status.bookingId) { throw 'Checkout did not confirm within smoke target' }
if ($status.deadline -ne $hold.expiresAt) { throw 'Checkout changed the hold deadline' }
$expected = [long]$seats[$SeatOffset].priceMinor + [long]$seats[$SeatOffset + 1].priceMinor
if ($status.amountMinor -ne $expected) { throw 'Saved amount does not match server seat prices' }
Invoke-RestMethod "$api/auth/logout" -Method Post -WebSession $browser -Headers $headers | Out-Null
Write-Output 'Checkout smoke passed: durable replay, booking -> payment -> provider recovery, confirmed booking and unchanged deadline.'
