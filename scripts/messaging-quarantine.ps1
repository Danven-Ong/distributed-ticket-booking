# Operator view and repair of one service's quarantined and parked Kafka records. List, Show and Parked are read-only.
# Replay asks the service to apply the stored bytes through its own listener path; Resolve records an operator decision.
# For a parked stream whose missing sequence will never arrive: Resend marks the producer's original outbox row unsent so
# its relay sends the same bytes again; AcknowledgeLost (only when the producer no longer holds the original) asks the
# consumer service to move the stream past that one sequence, under its own guards. DiscardParked closes a parked
# stream's waiting messages after the aggregate is settled by hand. No mode changes raw bytes, offsets or stream
# positions directly, and without -Confirm every mode is read-only.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [Parameter(Mandatory)][ValidateSet('booking', 'inventory', 'payment', 'reporting')][string]$Service,
    [Parameter(Mandatory)][ValidateSet('List', 'Show', 'Replay', 'Resolve', 'Parked', 'Resend', 'AcknowledgeLost', 'DiscardParked')][string]$Mode,
    [string]$Topic,
    [int]$Partition = -1,
    [long]$Offset = -1,
    [ValidateSet('REPROCESSED', 'DISCARDED')][string]$Resolution,
    [string]$Note,
    # Only for a row quarantined before keys were stored, after Show confirmed the body.
    [string]$Key,
    # Resend, AcknowledgeLost, DiscardParked: the parked stream, as Parked lists it.
    [string]$Source,
    [string]$Aggregate,
    # AcknowledgeLost: the missing sequence, and an explicit acknowledgement that its effect is lost.
    [long]$Sequence = -1,
    [switch]$AcknowledgeLoss,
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
function Find-Container([string]$composeService) {
    $found = docker ps -q --filter "label=com.docker.compose.project=$ComposeProject" `
        --filter "label=com.docker.compose.service=$composeService" 2>&1
    if ($LASTEXITCODE -ne 0) { throw "Could not list containers in Compose project ${ComposeProject}: $found" }
    return $found | Select-Object -First 1
}
$container = Find-Container $target.service
if (-not $container) { throw "No running $($target.service) container in Compose project $ComposeProject" }
$target.container = $container

# Values reach SQL only as psql variables (:'name'), never by string concatenation. -On selects another service's
# database (the producer, for Parked, Resend and AcknowledgeLost); the default is the -Service database.
function Invoke-Sql([string]$sql, [hashtable]$vars = @{}, [switch]$Table, [hashtable]$On = $target) {
    $psqlArgs = @('exec', '-i', $On.container, 'psql', '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', $On.user, '-d', $On.db)
    if (-not $Table) { $psqlArgs += @('-A', '-t') } else { $psqlArgs += @('-P', 'pager=off') }
    foreach ($name in $vars.Keys) { $psqlArgs += @('-v', "$name=$($vars[$name])") }
    $out = $sql | docker @psqlArgs
    if ($LASTEXITCODE -ne 0) { throw "SQL failed on $($On.service)" }
    return $out
}

$check = Invoke-Sql "SELECT current_database()||':'||(to_regclass('messaging.quarantine') IS NOT NULL)"
if ($check -ne "$($target.db):true") { throw "$($target.service) is not a $Service messaging database" }
Write-Output "Target: project $ComposeProject, $Service database $($container.Substring(0, 12))"
$hasStreams = (Invoke-Sql "SELECT to_regclass('messaging.stream_position') IS NOT NULL") -eq 't'
$hasParking = (Invoke-Sql "SELECT to_regclass('messaging.parked_message') IS NOT NULL") -eq 't'
$hasLostSequences = (Invoke-Sql "SELECT to_regclass('messaging.lost_sequence') IS NOT NULL") -eq 't'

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
    if ($hasLostSequences) {
        $lostState = Invoke-Sql "SELECT count(*) FILTER (WHERE acknowledged_at IS NULL AND refusal IS NULL)||' pending, '||count(*) FILTER (WHERE acknowledged_at IS NOT NULL)||' acknowledged' FROM messaging.lost_sequence"
        Write-Output "Lost-sequence requests: $lostState"
    }
    return
}

if ($Mode -in 'Parked', 'Resend', 'AcknowledgeLost', 'DiscardParked' -and -not $hasParking) { throw "$Service does not park messages" }

# The producer's outbox decides whether a missing sequence is late, resendable or gone. The row is matched by topic,
# aggregate and sequence, and its body must name the same producer and aggregate type: a consumer's stream name alone
# does not identify the producer's outbox stream (Booking's Inventory and Payment commands are both booking:checkout).
function Get-MissingState([string]$source, [string]$aggregate, [long]$sequence, [string]$topic) {
    $producer, $aggregateType = $source -split ':', 2
    if (-not $aggregateType) { $aggregateType = 'occurrence' }
    if (-not $targets.ContainsKey($producer) -or $producer -eq 'reporting') { return 'UNKNOWN' }
    $on = $targets[$producer].Clone()
    try {
        $on.container = Find-Container $on.service
        if (-not $on.container) { return 'UNKNOWN' }
        $vars = @{ topic = $topic; aggregate = $aggregate; sequence = $sequence; producer = $producer; type = $aggregateType }
        $row = Invoke-Sql -On $on "SELECT count(*)||'|'||COALESCE(bool_and(published_at IS NOT NULL)::text,'') FROM messaging.outbox WHERE $outboxMatch" $vars
    } catch {
        return 'UNKNOWN'
    }
    $count, $published = $row -split '\|', 2
    if ($count -eq '0') { return 'ABSENT' }
    if ($count -ne '1') { return 'UNKNOWN' }
    return $(if ($published -eq 'true') { 'PUBLISHED' } else { 'UNPUBLISHED' })
}
$outboxMatch = "topic=:'topic' AND aggregate_id=:'aggregate'::uuid AND sequence=:'sequence'::bigint AND body::jsonb->>'producer'=:'producer' AND body::jsonb->>'aggregateType'=:'type' AND body::jsonb->>'aggregateId'=:'aggregate' AND (body::jsonb->>'sequence')::bigint=:'sequence'::bigint"

# One row per parked stream: source|aggregate|topics|applied|parked|lowest|highest|oldest age|last error|request.
function Get-ParkedStreams([hashtable]$stream = $null) {
    $filter = if ($stream) { "AND p.producer=:'source' AND p.aggregate_id=:'aggregate'::uuid" } else { '' }
    $request = if ($hasLostSequences) {
        "(SELECT CASE WHEN l.acknowledged_at IS NOT NULL THEN 'acknowledged '||l.sequence WHEN l.refusal IS NOT NULL THEN 'refused '||l.sequence||': '||l.refusal ELSE 'pending '||l.sequence END FROM messaging.lost_sequence l WHERE l.producer=p.producer AND l.aggregate_id=p.aggregate_id ORDER BY l.sequence DESC LIMIT 1)"
    } else { "NULL" }
    $rows = Invoke-Sql @"
SELECT p.producer||'|'||p.aggregate_id||'|'||string_agg(DISTINCT p.topic,',')||'|'||s.sequence||'|'||count(*)||'|'||min(p.sequence)||'|'||
  max(p.sequence)||'|'||date_trunc('second',clock_timestamp()-min(p.parked_at))||'|'||COALESCE(max(p.last_error),'')||'|'||COALESCE($request,'')
FROM messaging.parked_message p
JOIN messaging.stream_position s ON s.producer=p.producer AND s.aggregate_id=p.aggregate_id
WHERE p.state='PARKED' $filter GROUP BY p.producer,p.aggregate_id,s.sequence ORDER BY min(p.parked_at);
"@ $(if ($stream) { $stream } else { @{} })
    foreach ($row in @($rows)) {
        if (-not $row) { continue }
        $f = $row -split '\|', 10
        $applied = [long]$f[3]; $lowest = [long]$f[5]
        $missing = if ($lowest -eq $applied + 1) { 'DRAINING' } elseif ($f[2] -match ',') { 'UNKNOWN' } else { Get-MissingState $f[0] $f[1] ($applied + 1) $f[2] }
        [pscustomobject]@{
            Source = $f[0]; Aggregate = $f[1]; Topic = $f[2]; Applied = $applied; WaitingFor = $applied + 1
            Parked = [long]$f[4]; Lowest = $lowest; Highest = [long]$f[6]; OldestAge = $f[7]; Missing = $missing
            Next = switch ($missing) {
                'DRAINING' { 'none: drains on the next pass' }
                'UNPUBLISHED' { 'wait: the producer has not sent it yet' }
                'PUBLISHED' { 'Resend' }
                'ABSENT' { 'AcknowledgeLost' }
                default { 'wait: producer database unreachable or ambiguous' }
            }
            Request = $f[9]; LastError = $f[8]
        }
    }
}

if ($Mode -eq 'Parked') {
    # A stream waits for the sequence after its applied position. Missing says where that sequence is: UNPUBLISHED
    # (late), PUBLISHED (Kafka lost it; Resend), ABSENT (gone everywhere; AcknowledgeLost) or UNKNOWN (wait).
    $streams = @(Get-ParkedStreams)
    if ($streams.Count -eq 0) { Write-Output 'No parked streams'; return }
    $streams | Format-Table Source, Aggregate, Topic, Applied, WaitingFor, Parked, Lowest, Highest, OldestAge, Missing, Next, Request, LastError -AutoSize -Wrap | Out-String -Width 300
    return
}

if ($Mode -in 'Resend', 'AcknowledgeLost') {
    if (-not $Source -or $Source -notmatch '^[A-Za-z0-9._:-]{1,200}$' -or $Aggregate -notmatch '^[0-9a-fA-F-]{36}$') {
        throw "$Mode needs -Source and -Aggregate of one parked stream, as Parked lists them"
    }
    $streamVars = @{ source = $Source; aggregate = $Aggregate }
    $stream = @(Get-ParkedStreams $streamVars) | Select-Object -First 1
    if (-not $stream) { throw "No parked messages for $Source $Aggregate in $Service" }
    if ($stream.Missing -eq 'DRAINING') { throw "Sequence $($stream.WaitingFor) is parked, not missing: it drains on the next pass" }
    $n = $stream.WaitingFor

    $positionSql = "SELECT sequence FROM messaging.stream_position WHERE producer=:'source' AND aggregate_id=:'aggregate'::uuid"
    # Waits until the stream has passed $atLeast and no parked message is ready to apply (the drain has caught up).
    function Wait-Drained([long]$atLeast) {
        $until = (Get-Date).AddSeconds($TimeoutSeconds)
        do {
            Start-Sleep -Seconds 1
            $state = Invoke-Sql "SELECT s.sequence||'|'||EXISTS(SELECT 1 FROM messaging.parked_message p WHERE p.producer=s.producer AND p.aggregate_id=s.aggregate_id AND p.state='PARKED' AND p.sequence<=s.sequence+1)::text FROM messaging.stream_position s WHERE s.producer=:'source' AND s.aggregate_id=:'aggregate'::uuid" $streamVars
            $position, $ready = $state -split '\|', 2
        } while (([long]$position -lt $atLeast -or $ready -eq 'true') -and (Get-Date) -lt $until)
        return [long]$position
    }
    function Show-Remaining {
        $left = Invoke-Sql "SELECT state||' '||count(*) FROM messaging.parked_message WHERE producer=:'source' AND aggregate_id=:'aggregate'::uuid AND (state='PARKED' OR resolved_at>clock_timestamp()-interval '10 minutes') GROUP BY state ORDER BY state" $streamVars
        Write-Output "Stream $Source $Aggregate in ${Service}: position $(Invoke-Sql $positionSql $streamVars); parked rows: $(@($left) -join ', ')"
    }

    if ($Mode -eq 'Resend') {
        if ($stream.Missing -ne 'PUBLISHED') {
            throw "Cannot resend sequence ${n}: the producer's outbox says $($stream.Missing) ($($stream.Next))"
        }
        $producer, $aggregateType = $Source -split ':', 2
        if (-not $aggregateType) { $aggregateType = 'occurrence' }
        $on = $targets[$producer].Clone(); $on.container = Find-Container $on.service
        # Every published row in the gap (sequence n up to the lowest parked one) is resent: Kafka usually lost them
        # together, and resending a row the consumer already applied is an exact duplicate.
        $last = $stream.Lowest - 1
        $vars = @{ topic = $stream.Topic; aggregate = $Aggregate; sequence = $n; last = $last; producer = $producer; type = $aggregateType }
        $gapMatch = $outboxMatch.Replace("sequence=:'sequence'::bigint AND", "sequence BETWEEN :'sequence'::bigint AND :'last'::bigint AND").Replace("(body::jsonb->>'sequence')::bigint=:'sequence'::bigint", "(body::jsonb->>'sequence')::bigint=sequence")
        $count = Invoke-Sql -On $on "SELECT count(*) FROM messaging.outbox WHERE $gapMatch AND published_at IS NOT NULL" $vars
        if (-not $Confirm) {
            Write-Output "Dry run: would mark $count of $producer's published outbox row(s) for $($stream.Topic) $Aggregate sequences $n..$last unsent, so its relay sends the same bytes again. Pass -Confirm."
            return
        }
        $updated = Invoke-Sql -On $on "WITH r AS (UPDATE messaging.outbox SET published_at=NULL,lease_id=NULL,lease_until=NULL WHERE $gapMatch AND published_at IS NOT NULL RETURNING 1) SELECT count(*) FROM r" $vars
        if ([int]$updated -lt 1) { throw 'Resend was not recorded: the outbox row changed; run Parked again' }
        Write-Output "Resend requested: $producer will send $updated record(s) of $($stream.Topic) $Aggregate, sequences $n..$last, again"
        $position = Wait-Drained $n
        Show-Remaining
        if ($position -lt $n) {
            throw "Sequence $n not applied after $TimeoutSeconds s: check that $producer's relay runs and that $Service consumes $($stream.Topic) (messaging-offsets.ps1 -Mode Check, messagingListener health)"
        }
        return
    }

    # AcknowledgeLost
    if (-not $hasLostSequences) { throw "$Service cannot acknowledge lost sequences (schema too old)" }
    if ($Sequence -ne $n) { throw "AcknowledgeLost needs -Sequence ${n}: the stream waits for sequence $n" }
    if (-not $AcknowledgeLoss) { throw "AcknowledgeLost needs -AcknowledgeLoss: sequence $n's effect is lost and later messages apply without it" }
    if (-not $Note -or $Note.Length -gt 200) { throw 'AcknowledgeLost needs a -Note of 1-200 characters naming the runbook used' }
    switch ($stream.Missing) {
        'ABSENT' { }
        'PUBLISHED' { throw "The producer still holds sequence ${n}: use -Mode Resend, which loses nothing" }
        'UNPUBLISHED' { throw "The producer has not sent sequence $n yet: wait for its relay" }
        default { throw "Cannot prove sequence $n is gone (producer database unreachable or ambiguous): wait" }
    }
    if (-not $Confirm) {
        Write-Output "Dry run: would ask $Service to acknowledge $Source $Aggregate sequence $n as lost; its $($stream.Parked) parked message(s) would then apply without it. Pass -Confirm."
        return
    }
    $vars = $streamVars.Clone(); $vars.sequence = $n; $vars.topic = $stream.Topic; $vars.note = $Note
    $filed = Invoke-Sql @"
WITH r AS (INSERT INTO messaging.lost_sequence(producer,aggregate_id,sequence,topic,note) VALUES (:'source',:'aggregate'::uuid,:'sequence'::bigint,:'topic',:'note')
  ON CONFLICT (producer,aggregate_id,sequence) DO UPDATE SET topic=EXCLUDED.topic,note=EXCLUDED.note,requested_at=clock_timestamp(),refusal=NULL
  WHERE messaging.lost_sequence.acknowledged_at IS NULL RETURNING 1) SELECT count(*) FROM r
"@ $vars
    if ($filed -ne '1') { throw "Sequence $n of $Source $Aggregate is already acknowledged lost" }
    $where = "producer=:'source' AND aggregate_id=:'aggregate'::uuid AND sequence=:'sequence'::bigint"
    $until = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        Start-Sleep -Seconds 1
        $state = Invoke-Sql "SELECT CASE WHEN acknowledged_at IS NOT NULL THEN 'acknowledged' WHEN refusal IS NOT NULL THEN 'refused' ELSE 'pending' END||'|'||COALESCE(refusal,'') FROM messaging.lost_sequence WHERE $where" $vars
        $outcome, $refusal = $state -split '\|', 2
    } while ($outcome -eq 'pending' -and (Get-Date) -lt $until)
    if ($outcome -eq 'pending') { throw "Request still pending after $TimeoutSeconds s: is the $Service service running?" }
    if ($outcome -eq 'refused') { throw "AcknowledgeLost refused: $refusal" }
    Write-Output "Acknowledged: $Service moved $Source $Aggregate past sequence $n"
    $null = Wait-Drained $n
    Show-Remaining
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
