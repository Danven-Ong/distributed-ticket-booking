# Reporting checks against a running stack. Never asserts absolute totals, so it works on a populated stack.
#   Snapshot   wait until FRESH, save the report to -Path
#   Delta      after checkout-smoke -ResultFile, wait until the occurrence moved by exactly that checkout
#   Same       wait until FRESH, require domain totals equal to the -Path snapshot (after a rebuild)
#   Quarantine produce one invalid fact as admin (disposable stacks only: fact topics keep it forever) and require
#              Reporting to quarantine it and publish the diagnostic with its own credentials
param(
    [Parameter(Mandatory)][ValidateSet('Snapshot', 'Delta', 'Same', 'Quarantine')][string]$Mode,
    [string]$Path,
    [string]$CheckoutResult,
    [string]$ComposeProject,
    [string]$ReportingBase = 'http://localhost:8084',
    [int]$TimeoutSeconds = 60
)
$ErrorActionPreference = 'Stop'
if (-not $env:REPORTING_READ_TOKEN) { throw 'Set REPORTING_READ_TOKEN to the value Reporting runs with' }
$url = "$($ReportingBase.TrimEnd('/'))/api/v1/reports/occurrences"
$headers = @{ Authorization = "Bearer $env:REPORTING_READ_TOKEN" }
$unauthorized = Invoke-WebRequest $url -SkipHttpErrorCheck
if ($unauthorized.StatusCode -ne 401) { throw 'Report API allowed unauthenticated access' }

function Get-Report { Invoke-RestMethod $url -Headers $headers }
function Wait-Report([scriptblock]$ready, [string]$what) {
    $until = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        $report = Get-Report
        if ($report.freshness.status -eq 'FRESH' -and (& $ready $report)) { return $report }
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $until)
    throw "Reporting did not reach: $what (freshness $($report.freshness.status))"
}
function Get-Domain($report) { [ordered]@{ occurrences = @($report.occurrences); unattributed = $report.unattributed } | ConvertTo-Json -Depth 6 -Compress }
function Get-Row($report, [string]$occurrence) {
    $row = @($report.occurrences | Where-Object { $_.occurrenceId -eq $occurrence }) | Select-Object -First 1
    if ($row) { return $row }
    return [pscustomobject]@{ confirmedBookings = 0; confirmedSeats = 0; cancelledBookings = 0; capturedMinor = 0; refundedMinor = 0; netCashFlowMinor = 0 }
}

switch ($Mode) {
    'Snapshot' {
        if (-not $Path) { throw 'Snapshot needs -Path' }
        $report = Wait-Report { $true } 'FRESH'
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent ($ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Path))) | Out-Null
        $report | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $Path
        Write-Output "Reporting snapshot saved: $(@($report.occurrences).Count) occurrence(s), FRESH"
    }
    'Delta' {
        if (-not $Path -or -not $CheckoutResult) { throw 'Delta needs -Path (snapshot) and -CheckoutResult' }
        $baseline = Get-Content -Raw -LiteralPath $Path | ConvertFrom-Json
        $checkout = Get-Content -Raw -LiteralPath $CheckoutResult | ConvertFrom-Json
        $before = Get-Row $baseline $checkout.occurrenceId
        $amount = [long]$checkout.amountMinor
        $expected = if ($checkout.cancelled) {
            @{ confirmedBookings = $before.confirmedBookings; confirmedSeats = $before.confirmedSeats; cancelledBookings = $before.cancelledBookings + 1
               capturedMinor = $before.capturedMinor + $amount; refundedMinor = $before.refundedMinor + $amount; netCashFlowMinor = $before.netCashFlowMinor }
        } else {
            @{ confirmedBookings = $before.confirmedBookings + 1; confirmedSeats = $before.confirmedSeats + $checkout.seats; cancelledBookings = $before.cancelledBookings
               capturedMinor = $before.capturedMinor + $amount; refundedMinor = $before.refundedMinor; netCashFlowMinor = $before.netCashFlowMinor + $amount }
        }
        $moved = {
            param($report)
            $row = Get-Row $report $checkout.occurrenceId
            foreach ($field in $expected.Keys) { if ([long]$row.$field -ne [long]$expected[$field]) { return $false } }
            return (($report.unattributed | ConvertTo-Json -Compress) -eq ($baseline.unattributed | ConvertTo-Json -Compress))
        }
        $report = Wait-Report $moved "occurrence $($checkout.occurrenceId) moved by checkout $($checkout.checkoutId)"
        $row = Get-Row $report $checkout.occurrenceId
        Write-Output "Reporting delta passed: cancelled $($before.cancelledBookings)->$($row.cancelledBookings), confirmed $($before.confirmedBookings)->$($row.confirmedBookings), captured +$amount, refunded +$([long]$row.refundedMinor - [long]$before.refundedMinor), net $($before.netCashFlowMinor)->$($row.netCashFlowMinor)"
    }
    'Same' {
        if (-not $Path) { throw 'Same needs -Path (snapshot)' }
        $expected = Get-Domain (Get-Content -Raw -LiteralPath $Path | ConvertFrom-Json)
        $report = Wait-Report { param($r) (Get-Domain $r) -eq $expected } 'domain totals equal to the snapshot'
        Write-Output "Reporting totals unchanged: $(@($report.occurrences).Count) occurrence(s), $($report.unattributed.payments) unattributed payment(s)"
    }
    'Quarantine' {
        if (-not $ComposeProject) { throw 'Quarantine needs -ComposeProject (a disposable stack)' }
        $kafka = docker compose -p $ComposeProject ps -q kafka
        $db = docker compose -p $ComposeProject ps -q reporting-db
        $published = "SELECT count(*) FROM messaging.outbox WHERE topic='messaging.quarantine.v1' AND published_at IS NOT NULL"
        $before = (Get-Report).diagnostics.quarantinedCount
        $sent = [int](docker exec $db psql -X -qAt -U reporting -d reporting -c $published)
        "$([guid]::NewGuid())|{`"smoke`":true}" | docker exec -i $kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 `
            --producer.config /tmp/admin.properties --topic booking.facts.v1 --property parse.key=true --property 'key.separator=|' | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'Could not produce the invalid fact' }
        $report = Wait-Report { param($r) $r.diagnostics.quarantinedCount -eq $before + 1 } 'one more quarantined record'
        $until = (Get-Date).AddSeconds($TimeoutSeconds)
        do { $now = [int](docker exec $db psql -X -qAt -U reporting -d reporting -c $published); Start-Sleep -Milliseconds 500 } while ($now -le $sent -and (Get-Date) -lt $until)
        if ($now -le $sent) { throw 'Reporting did not publish the quarantine diagnostic' }
        Write-Output "Reporting quarantine passed: invalid fact quarantined ($before -> $($report.diagnostics.quarantinedCount)) and its diagnostic published with Reporting's credentials"
    }
}
