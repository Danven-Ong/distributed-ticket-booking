# Operator view and repair of one service's quarantined and parked Kafka records. List, Show and Parked are read-only.
# Replay asks the service to apply the stored bytes through its own listener path; Resolve records an operator decision;
# DiscardParked closes a parked stream's waiting messages after the aggregate is settled by hand. None changes raw bytes, offsets or
# stream positions, and without -Confirm every mode is read-only.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [Parameter(Mandatory)][ValidateSet('booking', 'inventory', 'payment', 'reporting')][string]$Service,
    [Parameter(Mandatory)][ValidateSet('List', 'Show', 'Replay', 'Resolve', 'Parked', 'DiscardParked')][string]$Mode,
    [string]$Topic,
    [int]$Partition = -1,
    [long]$Offset = -1,
    [ValidateSet('REPROCESSED', 'DISCARDED')][string]$Resolution,
    [string]$Note,
    # Only for a row quarantined before keys were stored, after Show confirmed the body.
    [string]$Key,
    # DiscardParked: the parked stream, as Parked lists it.
    [string]$Source,
    [string]$Aggregate,
    [switch]$Confirm,
    [int]$TimeoutSeconds = 60
)
$ErrorActionPreference = 'Stop'
$targets = @{
    booking   = @{ service = 'postgres'; user = $env:POSTGRES_USER ?? 'ticket_booking'; db = $env:POSTGRES_DB ?? 'ticket_booking' }
    inventory = @{ service = 'inventory-db'; user = 'inventory'; db = 'inventory' }
    payment   = @{ service = 'payment-db'; user = 'payment'; db = 'payment' }
    reporting = @{ service = 'reporting-db'; user = 'reporting'; db = 'reporting' }
}
$target = $targets[$Service]

# Containers are found by the labels Compose stamps on them, independent of compose.yml, profiles or Compose version.
$found = docker ps -q --filter "label=com.docker.compose.project=$ComposeProject" `
    --filter "label=com.docker.compose.service=$($target.service)" 2>&1
if ($LASTEXITCODE -ne 0) { throw "Could not list containers in Compose project ${ComposeProject}: $found" }
$container = $found | Select-Object -First 1
if (-not $container) { throw "No running $($target.service) container in Compose project $ComposeProject" }

# Values reach SQL only as psql variables (:'name'), never by string concatenation.
function Invoke-Sql([string]$sql, [hashtable]$vars = @{}, [switch]$Table) {
    $psqlArgs = @('exec', '-i', $container, 'psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', $target.user, '-d', $target.db)
    if (-not $Table) { $psqlArgs += @('-A', '-t') } else { $psqlArgs += @('-P', 'pager=off') }
    foreach ($name in $vars.Keys) { $psqlArgs += @('-v', "$name=$($vars[$name])") }
    $out = $sql | docker @psqlArgs
    if ($LASTEXITCODE -ne 0) { throw "SQL failed on $($target.service)" }
    return $out
}

$check = Invoke-Sql "SELECT current_database()||':'||(to_regclass('messaging.quarantine') IS NOT NULL)"
if ($check -ne "$($target.db):true") { throw "$($target.service) is not a $Service messaging database" }
Write-Output "Target: project $ComposeProject, $Service database $($container.Substring(0, 12))"
$hasStreams = (Invoke-Sql "SELECT to_regclass('messaging.stream_position') IS NOT NULL") -eq 't'
$hasParking = (Invoke-Sql "SELECT to_regclass('messaging.parked_message') IS NOT NULL") -eq 't'

if ($Mode -eq 'List') {
    Invoke-Sql -Table @"
SELECT topic,partition_id AS partition,offset_id AS offset,record_key AS key,
  date_trunc('second',clock_timestamp()-created_at) AS age,reason,
  CASE WHEN replay_requested_at IS NOT NULL THEN 'requested' ELSE replay_error END AS replay
FROM messaging.quarantine WHERE resolved_at IS NULL ORDER BY created_at,topic,partition_id,offset_id;
"@
    $resolved = Invoke-Sql 'SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NOT NULL'
    Write-Output "Resolved rows retained: $resolved"
    if ($hasStreams) {
        $expired = Invoke-Sql "SELECT COALESCE(sum(expired_duplicate_count),0)||' across '||count(*) FILTER (WHERE expired_duplicate_count>0)||' stream(s)' FROM messaging.stream_position"
        Write-Output "Expired-receipt duplicates skipped: $expired"
    }
    if ($hasParking) {
        $parked = Invoke-Sql "SELECT count(*)||' message(s) in '||count(DISTINCT (producer,aggregate_id))||' stream(s)' FROM messaging.parked_message WHERE state='PARKED'"
        Write-Output "Parked behind a missing predecessor: $parked (see -Mode Parked)"
    }
    return
}

if ($Mode -in 'Parked', 'DiscardParked' -and -not $hasParking) { throw "$Service does not park messages" }

if ($Mode -eq 'Parked') {
    # A stream waits for the sequence after its applied position; replay or deliver that one and the rest drain in order.
    Invoke-Sql -Table @"
SELECT p.producer AS source,p.aggregate_id AS aggregate,s.sequence AS applied,s.sequence+1 AS waiting_for,
  count(*) AS parked,min(p.sequence) AS lowest,max(p.sequence) AS highest,
  date_trunc('second',clock_timestamp()-min(p.parked_at)) AS oldest_age,max(p.last_error) AS last_error
FROM messaging.parked_message p
JOIN messaging.stream_position s ON s.producer=p.producer AND s.aggregate_id=p.aggregate_id
WHERE p.state='PARKED' GROUP BY p.producer,p.aggregate_id,s.sequence ORDER BY min(p.parked_at);
"@
    return
}

if ($Mode -eq 'DiscardParked') {
    if (-not $Source -or $Source -notmatch '^[A-Za-z0-9._:-]{1,200}$' -or $Aggregate -notmatch '^[0-9a-fA-F-]{36}$') {
        throw 'DiscardParked needs -Source and -Aggregate of one parked stream, as Parked lists them'
    }
    if (-not $Note -or $Note.Length -gt 200) { throw 'DiscardParked needs a -Note of 1-200 characters naming the runbook used' }
    $stream = @{ source = $Source; aggregate = $Aggregate; note = $Note }
    $waiting = Invoke-Sql "SELECT count(*) FROM messaging.parked_message WHERE producer=:'source' AND aggregate_id=:'aggregate'::uuid AND state='PARKED'" $stream
    if ($waiting -eq '0') { throw "No parked messages for $Source $Aggregate" }
    Write-Output "DISCARDED never advances the stream: messages arriving later for it keep parking."
    if (-not $Confirm) {
        Write-Output "Dry run: would discard $waiting parked message(s) of $Source $Aggregate in $Service. Pass -Confirm."
        return
    }
    $updated = Invoke-Sql "WITH r AS (UPDATE messaging.parked_message SET state='DISCARDED',resolved_at=clock_timestamp(),resolution_note=:'note' WHERE producer=:'source' AND aggregate_id=:'aggregate'::uuid AND state='PARKED' RETURNING 1) SELECT count(*) FROM r" $stream
    Write-Output "Discarded $updated parked message(s) of $Source $Aggregate in $Service"
    return
}

if (-not $Topic -or $Topic -notmatch '^[A-Za-z0-9._-]{1,200}$' -or $Partition -lt 0 -or $Offset -lt 0) {
    throw "$Mode needs -Topic, -Partition and -Offset of one quarantined record"
}
$coordinates = @{ topic = $Topic; partition = $Partition; offset = $Offset }
$where = "topic=:'topic' AND partition_id=:'partition'::int AND offset_id=:'offset'::bigint"
$row = Invoke-Sql "SELECT COALESCE(record_key,'')||'|'||CASE WHEN resolved_at IS NULL THEN 'open' ELSE 'resolved' END||'|'||COALESCE(resolution,'')||'|'||CASE WHEN replay_requested_at IS NULL THEN 'idle' ELSE 'pending' END||'|'||COALESCE(replay_error,'') FROM messaging.quarantine WHERE $where" $coordinates
if (-not $row) { throw "No quarantined record at $Topic/$Partition/$Offset in $Service" }
$storedKey, $isResolved, $storedResolution, $requested, $replayError = $row -split '\|', 5

function Show-Stream {
    if (-not $hasStreams -or $storedKey -notmatch '^[0-9a-fA-F-]{36}$') { return }
    $streams = Invoke-Sql "SELECT producer||' sequence='||sequence||' prunedThrough='||receipts_pruned_through FROM messaging.stream_position WHERE aggregate_id=:'key'::uuid ORDER BY producer" @{ key = $storedKey }
    foreach ($s in @($streams)) { if ($s) { Write-Output "Stream $s (a successor waits until this record's sequence is applied)" } }
}

if ($Mode -eq 'Show') {
    Invoke-Sql -Table "SELECT topic,partition_id AS partition,offset_id AS offset,record_key AS key,created_at,reason,resolution,resolved_at,resolution_note,replay_error FROM messaging.quarantine WHERE $where;" $coordinates
    Write-Output 'Body:'
    Invoke-Sql "SELECT CASE WHEN octet_length(raw_body)=0 THEN '(empty Kafka value)' ELSE encode(raw_body,'escape') END FROM messaging.quarantine WHERE $where" $coordinates
    Show-Stream
    return
}

if ($isResolved -eq 'resolved') { throw "Already resolved as $storedResolution; nothing to do" }

if ($Mode -eq 'Replay') {
    if ($Key -and $storedKey) { throw '-Key is only for a row quarantined before keys were stored; this row has one' }
    if (-not $Key -and -not $storedKey) { throw 'This row has no stored key: inspect it with Show, then pass the original key with -Key' }
    if ($Key -and $Key -notmatch '^[A-Za-z0-9._:-]{1,200}$') { throw '-Key must be the original Kafka key' }
    if (-not $Confirm) {
        Write-Output "Dry run: would ask $Service to replay $Topic/$Partition/$Offset$(if ($Key) { " with key $Key" }). Pass -Confirm."
        return
    }
    $vars = $coordinates.Clone(); $vars.key = $Key
    $set = if ($Key) { "record_key=:'key'," } else { '' }
    $updated = Invoke-Sql "WITH r AS (UPDATE messaging.quarantine SET ${set}replay_requested_at=clock_timestamp(),replay_error=NULL WHERE $where AND resolved_at IS NULL RETURNING 1) SELECT count(*) FROM r" $vars
    if ($updated -ne '1') { throw 'Replay request was not recorded' }
    $until = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        Start-Sleep -Seconds 1
        $state = Invoke-Sql "SELECT COALESCE(resolution,'')||'|'||CASE WHEN replay_requested_at IS NULL THEN 'idle' ELSE 'pending' END||'|'||COALESCE(replay_error,'') FROM messaging.quarantine WHERE $where" $coordinates
        $outcome, $pending, $refusal = $state -split '\|', 3
    } while ($pending -eq 'pending' -and (Get-Date) -lt $until)
    if ($outcome -eq 'REPLAYED') { Write-Output "Replayed: $Service applied $Topic/$Partition/$Offset and resolved it as REPLAYED"; return }
    if ($pending -eq 'pending') { throw "Replay still pending after $TimeoutSeconds s: is the $Service service running?" }
    Show-Stream
    throw "Replay refused: $refusal"
}

# Resolve
if (-not $Resolution) { throw 'Resolve needs -Resolution REPROCESSED or DISCARDED' }
if (-not $Note -or $Note.Length -gt 200) { throw 'Resolve needs a -Note of 1-200 characters explaining the decision' }
if ($Resolution -eq 'DISCARDED') {
    Show-Stream
    Write-Output 'DISCARDED never advances a stream: successors waiting on this sequence stay parked.'
}
if (-not $Confirm) {
    Write-Output "Dry run: would resolve $Topic/$Partition/$Offset in $Service as $Resolution. Pass -Confirm."
    return
}
$vars = $coordinates.Clone(); $vars.resolution = $Resolution; $vars.note = $Note
$updated = Invoke-Sql "WITH r AS (UPDATE messaging.quarantine SET resolved_at=clock_timestamp(),resolution=:'resolution',resolution_note=:'note',replay_requested_at=NULL WHERE $where AND resolved_at IS NULL RETURNING 1) SELECT count(*) FROM r" $vars
if ($updated -ne '1') { throw 'Resolution was not recorded' }
Write-Output "Resolved $Topic/$Partition/$Offset in $Service as $Resolution"
