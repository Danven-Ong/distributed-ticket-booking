# Quarantine repair against a running disposable stack, after the Reporting quarantine probe: List shows the probe,
# Replay is refused because the bytes are still invalid (proving the replay worker runs and records why), and Resolve
# DISCARDED with a note brings the Reporting API's unresolved count back to zero.
# Then lost-sequence repair on a synthetic Booking stream (payment results for a checkout that does not exist): Parked
# reads Payment's outbox (PUBLISHED, then ABSENT), Resend and AcknowledgeLost refuse what they must, Booking's worker
# refuses a gap younger than its minimum age, then acknowledges the aged gap; the parked placeholder drains, fails
# validation and is quarantined, and is resolved DISCARDED. Disposable stacks only.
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

function Invoke-Db([string]$service, [string]$user, [string]$database, [string]$sql) {
    $container = docker ps -q --filter "label=com.docker.compose.project=$ComposeProject" --filter "label=com.docker.compose.service=$service"
    $out = $sql | docker exec -i $container psql -X -q -v ON_ERROR_STOP=1 -At -U $user -d $database
    if ($LASTEXITCODE -ne 0) { throw "SQL failed on $service" }
    return $out
}
function Assert-Refused([scriptblock]$action, [string]$pattern) {
    try { & $action | Out-Null } catch {
        if ("$_" -notmatch $pattern) { throw "Expected a refusal matching '$pattern', got: $_" }
        Write-Output "Refused as expected: $_"
        return
    }
    throw "Expected a refusal matching '$pattern'"
}
$bookingUser = $env:POSTGRES_USER ?? 'ticket_booking'; $bookingDb = $env:POSTGRES_DB ?? 'ticket_booking'
function Invoke-Booking([string]$sql) { Invoke-Db 'postgres' $bookingUser $bookingDb $sql }
function Invoke-Payment([string]$sql) { Invoke-Db 'payment-db' 'payment' 'payment' $sql }

$aggregate = [guid]::NewGuid().ToString()
$parkedOffset = 900000000 + (Get-Random -Maximum 99999)
Invoke-Booking @"
INSERT INTO messaging.stream_position(producer,aggregate_id,sequence) VALUES ('payment:checkout','$aggregate',1);
INSERT INTO messaging.parked_message(message_id,body_hash,producer,aggregate_id,sequence,topic,partition_id,offset_id,record_key,raw_body)
VALUES (gen_random_uuid(),'ci','payment:checkout','$aggregate',3,'payment.results.v1',0,$parkedOffset,'$aggregate',convert_to('{}','UTF8'));
"@ | Out-Null
$outboxId = [guid]::NewGuid().ToString()
Invoke-Payment "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,published_at) VALUES ('$outboxId','checkout','$aggregate',2,'payment.results.v1','{""producer"":""payment"",""aggregateType"":""checkout"",""aggregateId"":""$aggregate"",""sequence"":2}',clock_timestamp())" | Out-Null
$common = @{ ComposeProject = $ComposeProject; Service = 'booking'; Source = 'payment:checkout'; Aggregate = $aggregate; TimeoutSeconds = 30 }

$parked = & $repair -ComposeProject $ComposeProject -Service booking -Mode Parked | Out-String
if ($parked -notmatch "$aggregate.*PUBLISHED\s+Resend") { throw "Parked did not show the published original:`n$parked" }
$dry = & $repair @common -Mode Resend | Out-String
if ($dry -notmatch 'Dry run: would mark 1 of payment') { throw "Resend dry run: $dry" }
Assert-Refused { & $repair @common -Mode AcknowledgeLost -Sequence 2 -AcknowledgeLoss -Note 'CI' -Confirm } 'still holds sequence 2: use -Mode Resend'

Invoke-Payment "DELETE FROM messaging.outbox WHERE id='$outboxId'" | Out-Null
$parked = & $repair -ComposeProject $ComposeProject -Service booking -Mode Parked | Out-String
if ($parked -notmatch "$aggregate.*ABSENT\s+AcknowledgeLost") { throw "Parked did not show the absent original:`n$parked" }
Assert-Refused { & $repair @common -Mode Resend -Confirm } 'Cannot resend sequence 2: .*ABSENT'
Assert-Refused { & $repair @common -Mode AcknowledgeLost -Sequence 3 -AcknowledgeLoss -Note 'CI' -Confirm } 'needs -Sequence 2'
Assert-Refused { & $repair @common -Mode AcknowledgeLost -Sequence 2 -Note 'CI' -Confirm } 'needs -AcknowledgeLoss'
Assert-Refused { & $repair @common -Mode AcknowledgeLost -Sequence 2 -AcknowledgeLoss -Note 'CI smoke: synthetic stream' -Confirm } 'refused: Gap is younger than'

Invoke-Booking "UPDATE messaging.parked_message SET parked_at=clock_timestamp()-interval '16 minutes' WHERE aggregate_id='$aggregate'" | Out-Null
$accepted = & $repair @common -Mode AcknowledgeLost -Sequence 2 -AcknowledgeLoss -Note 'CI smoke: synthetic stream' -Confirm | Out-String
Write-Output $accepted
if ($accepted -notmatch 'Acknowledged: booking moved payment:checkout') { throw "AcknowledgeLost was not accepted: $accepted" }
$state = Invoke-Booking "SELECT (SELECT sequence FROM messaging.stream_position WHERE producer='payment:checkout' AND aggregate_id='$aggregate')||'|'||(SELECT state FROM messaging.parked_message WHERE aggregate_id='$aggregate')||'|'||(SELECT count(*) FROM messaging.lost_sequence WHERE aggregate_id='$aggregate' AND acknowledged_at IS NOT NULL)"
if ($state -ne '2|QUARANTINED|1') { throw "Expected position 2, placeholder quarantined, 1 acknowledgement; got $state" }

& $repair -ComposeProject $ComposeProject -Service booking -Mode Resolve -Topic payment.results.v1 -Partition 0 -Offset $parkedOffset `
    -Resolution DISCARDED -Note 'CI smoke: synthetic placeholder, no effect owed' -Confirm
Write-Output "Lost-sequence repair passed: Parked read the producer outbox, Resend and AcknowledgeLost refused unsafe requests, the worker refused a young gap and acknowledged an aged one, and the stream drained"
