# Seat availability is reused for up to a second, and still answered when Redis is stopped.
param([string]$ApiBase = 'http://127.0.0.1:8080/api/v1', [guid]$OccurrenceId = '00000000-0000-0000-0000-000000000001')
$ErrorActionPreference = 'Stop'
$page = "$($ApiBase.TrimEnd('/'))/events/$OccurrenceId/availability"

# A copy's first Redis connection can exceed the 100 ms limit, and it then skips Redis for a second. Get that over with.
1..4 | ForEach-Object { Invoke-RestMethod $page | Out-Null }
Start-Sleep -Milliseconds 1200

# Quick reads must share snapshots (about one per second); a new one must appear once the lifetime has passed.
$clock = [Diagnostics.Stopwatch]::StartNew()
$times = 1..20 | ForEach-Object { (Invoke-RestMethod $page).asOf }
if (@($times | Sort-Object -Unique).Count -gt $clock.Elapsed.TotalSeconds + 2) { throw 'Quick reads did not reuse a saved answer: the cache is not working' }
Start-Sleep -Milliseconds 1200
if ((Invoke-RestMethod $page).asOf -eq $times[-1]) { throw 'An answer outlived its lifetime' }

docker compose stop redis
if ($LASTEXITCODE -ne 0) { throw 'Could not stop Redis' }
$times = 1..10 | ForEach-Object { $answer = Invoke-RestMethod $page -TimeoutSec 5; if ($answer.seats.Count -eq 0) { throw 'No seats without Redis' }; $answer.asOf }
if (@($times | Sort-Object -Unique).Count -ne 10) { throw 'Reads without Redis were not live' }
docker compose start redis
if ($LASTEXITCODE -ne 0) { throw 'Could not restart Redis' }
Write-Output 'Availability cache smoke passed: answers shared for up to a second, and read live while Redis was stopped.'
