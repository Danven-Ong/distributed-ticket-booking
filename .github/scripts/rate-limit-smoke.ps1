# Through the load balancer: both copies of Booking share one count, a refused customer can still finish a purchase,
# nobody can hide behind a made-up address, and customers can still hold seats while Redis is stopped.
param([string]$ApiBase = 'http://127.0.0.1:8080/api/v1', [guid]$OccurrenceId = '00000000-0000-0000-0000-000000000001')
$ErrorActionPreference = 'Stop'
$api = $ApiBase.TrimEnd('/')

function Send-Login([string]$Username, [string]$Password, [hashtable]$Extra = @{}) {
    $csrf = Invoke-RestMethod "$api/auth/csrf" -SessionVariable browser
    $answer = Invoke-WebRequest "$api/auth/login" -Method Post -WebSession $browser -SkipHttpErrorCheck `
        -Headers (@{ $csrf.headerName = $csrf.token } + $Extra) -ContentType 'application/x-www-form-urlencoded' -Body @{ username = $Username; password = $Password }
    @{ status = [int]$answer.StatusCode; browser = $browser }
}
function Send-Hold([string[]]$Seats, [string]$Event = $OccurrenceId) {
    Invoke-WebRequest "$api/holds" -Method Post -WebSession $bob.browser -SkipHttpErrorCheck -ContentType 'application/json' `
        -Headers ($token + @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }) -Body (@{ occurrenceId = $Event; seatIds = $Seats } | ConvertTo-Json)
}

# A copy's first Redis connection can exceed the 100 ms limit, and it then skips Redis for a second. Get that over with.
1..4 | ForEach-Object { Invoke-RestMethod "$api/events/$OccurrenceId/availability" | Out-Null }
$bob = Send-Login 'bob' 'demo-password'
if ($bob.status -ne 200) { throw "Login answered $($bob.status)" }
$csrf = Invoke-RestMethod "$api/auth/csrf" -WebSession $bob.browser
$token = @{ $csrf.headerName = $csrf.token }
1..4 | ForEach-Object { Send-Login 'nobody' 'wrong' | Out-Null }
Start-Sleep -Milliseconds 1200

# One real hold, then unknown events until refused. 10 a minute, plus one token back every 6 s.
$seats = @((Invoke-RestMethod "$api/events/$OccurrenceId/availability").seats | Where-Object status -eq 'AVAILABLE')
$clock = [Diagnostics.Stopwatch]::StartNew()
$first = Send-Hold $seats[0].id
if ($first.StatusCode -notin 200, 202) { throw "The first hold answered $($first.StatusCode)" }
$hold = $first.Content | ConvertFrom-Json
$allowed = 1
while (($answer = Send-Hold ([guid]::NewGuid()) ([guid]::NewGuid())).StatusCode -ne 429) { $allowed++; if ($allowed -gt 30) { throw 'Holds are not limited' } }
$most = 11 + [math]::Floor($clock.Elapsed.TotalSeconds / 6)
if ($allowed -lt 10 -or $allowed -gt $most) { throw "$allowed holds got through instead of 10 to $($most): the copies do not share one count" }
if ([int]"$($answer.Headers.'Retry-After')" -notin 1..6) { throw 'A refusal must say when to try again' }

# Refused for new holds, yet the purchase already started goes through.
$until = (Get-Date).AddSeconds(35)
while (($hold = Invoke-RestMethod "$api/holds/$($hold.id)" -WebSession $bob.browser).creationStatus -eq 'PENDING') { if ((Get-Date) -gt $until) { throw 'Hold stayed pending' }; Start-Sleep -Milliseconds 200 }
$checkout = Invoke-RestMethod "$api/checkouts" -Method Post -WebSession $bob.browser -ContentType 'application/json' `
    -Headers ($token + @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }) -Body (@{ holdId = $hold.id } | ConvertTo-Json)
while (($checkout = Invoke-RestMethod "$api/checkouts/$($checkout.id)" -WebSession $bob.browser).status -ne 'CONFIRMED') { if ((Get-Date) -gt $until) { throw "Purchase stopped at $($checkout.status)" }; Start-Sleep -Milliseconds 250 }
Invoke-RestMethod "$api/bookings/$($checkout.bookingId)/cancellation" -Method Post -WebSession $bob.browser -Headers ($token + @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }) | Out-Null

# A new made-up address on every attempt must not give a password guesser more attempts.
$guesses = 1..14 | ForEach-Object { (Send-Login 'carol' 'wrong' @{ 'X-Forwarded-For' = "203.0.113.$_" }).status }
if ($guesses[-1] -ne 429) { throw "Password guesses were not limited: $guesses" }

docker compose stop redis
if ($LASTEXITCODE -ne 0) { throw 'Could not stop Redis' }
$without = 1..5 | ForEach-Object { (Send-Hold ([guid]::NewGuid()) ([guid]::NewGuid())).StatusCode }
if ($without -contains 429 -or ($without | Where-Object { $_ -ge 500 })) { throw "Holds without Redis answered: $without" }
$until = (Get-Date).AddSeconds(35)
$first = Send-Hold $seats[1].id
if ($first.StatusCode -notin 200, 202) { throw "A hold without Redis answered $($first.StatusCode)" }
$id = ($first.Content | ConvertFrom-Json).id
while (($hold = Invoke-RestMethod "$api/holds/$id" -WebSession $bob.browser).creationStatus -eq 'PENDING') { if ((Get-Date) -gt $until) { throw 'Hold stayed pending' }; Start-Sleep -Milliseconds 200 }
if ($hold.creationStatus -ne 'ACCEPTED') { throw "Hold without Redis: $($hold.creationStatus)" }
Invoke-RestMethod "$api/holds/$id" -Method Delete -WebSession $bob.browser -Headers $token | Out-Null
docker compose start redis
if ($LASTEXITCODE -ne 0) { throw 'Could not restart Redis' }
Write-Output "Rate limit smoke passed: $allowed holds allowed across both copies, the open purchase finished, guessing was refused, and holds worked without Redis."
