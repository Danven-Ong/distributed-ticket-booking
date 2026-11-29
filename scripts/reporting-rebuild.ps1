# Offline Reporting rebuild: stop the projector, reset its group to the earliest offsets, empty its projections,
# restart and wait until FRESH. Never touches producer databases or any other consumer group.
# The offset reset runs before the truncate: if the script stops between them, the replay lands on the old rows and
# the version fence makes it harmless. The reverse order could leave empty tables resuming from old offsets.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [switch]$Confirm,
    [string]$ReportingBase = 'http://localhost:8084',
    [int]$TimeoutSeconds = 300
)
$ErrorActionPreference = 'Stop'
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$group = 'reporting-projections-v1'
if (-not $env:REPORTING_READ_TOKEN) { throw 'Set REPORTING_READ_TOKEN to the value Reporting runs with' }

# Finds containers by the labels Compose stamps on them, so the lookup never re-reads compose.yml and does not depend
# on profiles, environment interpolation or the installed Compose version.
function Get-Container([string]$service, [switch]$Running) {
    $found = docker ps -a -q --filter "label=com.docker.compose.project=$ComposeProject" `
        --filter "label=com.docker.compose.service=$service" 2>&1
    if ($LASTEXITCODE -ne 0) { throw "Could not list $service containers in Compose project ${ComposeProject}: $found" }
    $id = $found | Select-Object -First 1
    if (-not $id) { throw "No $service container in Compose project $ComposeProject" }
    if ($Running -and (docker inspect -f '{{.State.Running}}' $id) -ne 'true') { throw "$service is not running" }
    return $id
}
$reporting = Get-Container reporting
$db = Get-Container reporting-db -Running
$kafka = Get-Container kafka -Running
$check = docker exec $db psql -X -qAt -U reporting -d reporting -c "SELECT current_database()||':'||(to_regclass('reporting.checkout_projection') IS NOT NULL)"
if ($LASTEXITCODE -ne 0 -or $check -ne 'reporting:true') { throw 'Target is not a Reporting database' }
Write-Output "Target: project $ComposeProject, Reporting $($reporting.Substring(0, 12)), database $($db.Substring(0, 12)), group $group"
if (-not $Confirm) {
    Write-Output 'Dry run only. Pass -Confirm to stop Reporting and rebuild its projections.'
    return
}

# Every partition of both fact topics must have a committed offset equal to its earliest retained offset.
function Assert-GroupAtEarliest {
    $earliest = @{}
    foreach ($topic in 'booking.facts.v1', 'payment.facts.v1') {
        $lines = docker exec $kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 `
            --command-config /tmp/admin.properties --topic $topic --time -2 2>&1
        if ($LASTEXITCODE -ne 0) { throw "could not read earliest offsets for $topic" }
        foreach ($line in @($lines)) {
            if ("$line" -match '^([\w.-]+):(\d+):(\d+)$') { $earliest["$($Matches[1]):$($Matches[2])"] = [long]$Matches[3] }
        }
    }
    if ($earliest.Count -eq 0) { throw 'no fact-topic partitions found' }
    $described = docker exec $kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 `
        --command-config /tmp/admin.properties --describe --group $group --offsets 2>&1
    if ($LASTEXITCODE -ne 0) { throw 'could not describe group offsets' }
    $committed = @{}
    foreach ($line in @($described)) {
        $cols = "$line".Trim() -split '\s+'
        if ($cols.Count -ge 4 -and $cols[0] -eq $group -and $cols[2] -match '^\d+$') { $committed["$($cols[1]):$($cols[2])"] = $cols[3] }
    }
    foreach ($partition in $earliest.Keys) {
        if (-not $committed.ContainsKey($partition) -or $committed[$partition] -ne "$($earliest[$partition])") {
            throw "group $group is not at the earliest offset on $partition (committed '$($committed[$partition])', earliest $($earliest[$partition]))"
        }
    }
    return $earliest.Count
}

$started = Get-Date
function Write-Step([string]$done) { Write-Output ("  {0,5:N1} s  {1}" -f ((Get-Date) - $started).TotalSeconds, $done) }
$step = '1 stop Reporting'
try {
    # The verified container itself: `docker compose start` would also rerun dependencies such as kafka-setup.
    docker stop --time 30 $reporting | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'stop failed' }
    Write-Step 'Reporting stopped'

    $step = '2 confirm the group has no members'
    $members = docker exec $kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 `
        --command-config /tmp/admin.properties --describe --group $group --members 2>&1 | Out-String
    if ($members -notmatch 'has no active members|does not exist') { throw "group $group still has members:`n$members" }

    $step = '3 reset the group to the earliest offsets'
    # kafka-consumer-groups can print an error (for example, group not inactive) and still exit 0, so the exit code
    # alone never authorizes the truncate. Read the committed offsets back and require earliest on every partition.
    $reset = docker exec $kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 `
        --command-config /tmp/admin.properties --reset-offsets --to-earliest --group $group `
        --topic booking.facts.v1 --topic payment.facts.v1 --execute 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0 -or $reset -match '(?i)error|exception') { throw "offset reset failed:`n$reset" }
    $verified = Assert-GroupAtEarliest
    Write-Step "group reset to earliest (verified on $verified partitions)"

    $step = '4 truncate projections and mark REBUILDING'
    Get-Content -Raw (Join-Path $root 'services/reporting/ops/rebuild.sql') |
        docker exec -i $db psql -X -q -v ON_ERROR_STOP=1 -U reporting -d reporting
    if ($LASTEXITCODE -ne 0) { throw 'rebuild SQL failed' }
    Write-Step 'projections truncated, REBUILDING'
} catch {
    Write-Output "Rebuild stopped at step $step; Reporting is left stopped. Fix the cause and rerun this script."
    throw
}

$step = '5 restart and catch up'
docker start $reporting | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Reporting did not start; projections are empty and REBUILDING. Start it and rerun the wait.' }
$headers = @{ Authorization = "Bearer $env:REPORTING_READ_TOKEN" }
$until = (Get-Date).AddSeconds($TimeoutSeconds)
$report = $null
$serving = $false
Write-Step 'Reporting started'
do {
    Start-Sleep -Seconds 2
    try { $report = Invoke-RestMethod "$($ReportingBase.TrimEnd('/'))/api/v1/reports/occurrences" -Headers $headers } catch { $report = $null }
    if ($report -and -not $serving) { $serving = $true; Write-Step "API serving ($($report.freshness.status))" }
} while ((-not $report -or $report.freshness.status -ne 'FRESH') -and (Get-Date) -lt $until)
if (-not $report -or $report.freshness.status -ne 'FRESH') {
    throw "Reporting is running but not FRESH after $TimeoutSeconds s (status $($report.freshness.status)); REBUILDING stays visible."
}
$seconds = [int]((Get-Date) - $started).TotalSeconds
Write-Output "Rebuild complete in $seconds s: $(@($report.occurrences).Count) occurrence(s), $($report.unattributed.payments) unattributed payment(s), $($report.diagnostics.quarantinedCount) quarantined."
