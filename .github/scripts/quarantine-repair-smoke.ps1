# Quarantine repair against a running disposable stack, after the Reporting quarantine probe: List shows the probe,
# Replay is refused because the bytes are still invalid (proving the replay worker runs and records why), and Resolve
# DISCARDED with a note brings the Reporting API's unresolved count back to zero. Disposable stacks only.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [string]$ReportingBase = 'http://localhost:8084'
)
$ErrorActionPreference = 'Stop'
if (-not $env:REPORTING_READ_TOKEN) { throw 'Set REPORTING_READ_TOKEN to the value Reporting runs with' }
$repair = Join-Path $PSScriptRoot '../../scripts/messaging-quarantine.ps1'
$url = "$($ReportingBase.TrimEnd('/'))/api/v1/reports/occurrences"
$headers = @{ Authorization = "Bearer $env:REPORTING_READ_TOKEN" }

$db = docker ps -q --filter "label=com.docker.compose.project=$ComposeProject" --filter 'label=com.docker.compose.service=reporting-db'
$row = docker exec $db psql -X -qAt -U reporting -d reporting -c "SELECT topic||'|'||partition_id||'|'||offset_id FROM messaging.quarantine WHERE resolved_at IS NULL ORDER BY created_at DESC LIMIT 1"
if (-not $row) { throw 'No unresolved Reporting quarantine row; run the Reporting quarantine probe first' }
$topic, $partition, $offset = $row -split '\|'
$before = (Invoke-RestMethod $url -Headers $headers).diagnostics.unresolvedQuarantinedCount
if ($before -lt 1) { throw "Reporting API reports $before unresolved quarantined record(s), expected at least 1" }

$list = & $repair -ComposeProject $ComposeProject -Service reporting -Mode List | Out-String
if ($list -notmatch [regex]::Escape("$offset")) { throw "List did not show $topic/$partition/$offset" }

$refused = $false
try {
    & $repair -ComposeProject $ComposeProject -Service reporting -Mode Replay -Topic $topic -Partition $partition -Offset $offset -Confirm
} catch {
    if ("$_" -notmatch 'Replay refused: \S') { throw }
    $refused = $true
    Write-Output "Replay of the still-invalid probe was refused as expected: $_"
}
if (-not $refused) { throw 'Replay of an invalid record must be refused and leave it unresolved' }
# The refusal must come from Reporting's replay worker, recorded on the row, not from the script giving up early.
$recorded = docker exec $db psql -X -qAt -U reporting -d reporting -c "SELECT COALESCE(replay_error,'')||'|'||(resolved_at IS NULL)::text||'|'||(replay_requested_at IS NULL)::text FROM messaging.quarantine WHERE topic='$topic' AND partition_id=$partition AND offset_id=$offset"
$reason, $unresolved, $cleared = $recorded -split '\|', 3
if (-not $reason -or $unresolved -ne 'true' -or $cleared -ne 'true') { throw "Replay refusal not recorded by the worker: $recorded" }
Write-Output "Worker recorded the refusal: $reason"

& $repair -ComposeProject $ComposeProject -Service reporting -Mode Resolve -Topic $topic -Partition $partition -Offset $offset `
    -Resolution DISCARDED -Note 'CI probe: invalid by design, no effect owed' -Confirm
$after = (Invoke-RestMethod $url -Headers $headers).diagnostics.unresolvedQuarantinedCount
if ($after -ne $before - 1) { throw "Unresolved count went $before -> $after, expected $($before - 1)" }
Write-Output "Quarantine repair passed: listed, replay refused with a recorded reason, resolved DISCARDED ($before -> $after unresolved)"
