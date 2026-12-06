# Consumer positions against what Kafka still retains. Check is read-only and exits 1 when a partition needs
# attention. Reset acknowledges that records were lost
# (deleted by retention before the group read them) and moves one stopped group's partition to the log start; without
# -Confirm it only prints what it would do. Consumers never choose a start position by themselves
# (auto.offset.reset=none), so a refused partition stays stopped until this is run.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [Parameter(Mandatory)][ValidateSet('Check', 'Reset')][string]$Mode,
    [ValidateSet('booking-catalog-v1', 'booking-payments-v1', 'inventory-catalog-v1', 'payment-workflows-v1',
        'reporting-projections-v1')][string]$Group,
    [string]$Topic,
    [int]$Partition = -1,
    [switch]$AcknowledgeLoss,
    [string]$Note,
    [switch]$Confirm
)
$ErrorActionPreference = 'Stop'
$groups = 'booking-catalog-v1', 'booking-payments-v1', 'inventory-catalog-v1', 'payment-workflows-v1', 'reporting-projections-v1'

$found = docker ps -q --filter "label=com.docker.compose.project=$ComposeProject" --filter 'label=com.docker.compose.service=kafka' 2>&1
if ($LASTEXITCODE -ne 0) { throw "Could not list containers in Compose project ${ComposeProject}: $found" }
$kafka = $found | Select-Object -First 1
if (-not $kafka) { throw "No running kafka container in Compose project $ComposeProject" }

function Invoke-Kafka([string]$tool, [string[]]$arguments) {
    $out = docker exec $kafka "/opt/kafka/bin/$tool" --bootstrap-server localhost:9092 --command-config /tmp/admin.properties @arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "$tool failed: $($out | Out-String)" }
    return @($out)
}

# Committed offset per topic:partition for one group; '-' means none is committed.
function Get-Committed([string]$group) {
    $committed = @{}
    $members = $null
    foreach ($line in (Invoke-Kafka kafka-consumer-groups.sh @('--describe', '--group', $group, '--offsets'))) {
        $text = "$line"
        if ($text -match 'has no active members') { $members = 'none' }
        if ($text -match 'does not exist') { return @{ committed = $committed; members = 'none' } }
        $cols = $text.Trim() -split '\s+'
        if ($cols.Count -ge 4 -and $cols[0] -eq $group -and $cols[2] -match '^\d+$') {
            $committed["$($cols[1]):$($cols[2])"] = $cols[3]
        }
    }
    return @{ committed = $committed; members = $members ?? 'active' }
}

function Get-LogStart([string]$topic) {
    $start = @{}
    foreach ($line in (Invoke-Kafka kafka-get-offsets.sh @('--topic', $topic, '--time', '-2'))) {
        if ("$line" -match '^([\w.-]+):(\d+):(\d+)$') { $start["$($Matches[1]):$($Matches[2])"] = [long]$Matches[3] }
    }
    return $start
}

if ($Mode -eq 'Check') {
    $rows = foreach ($g in ($Group ? @($Group) : $groups)) {
        $state = Get-Committed $g
        $topics = $state.committed.Keys | ForEach-Object { ($_ -split ':')[0] } | Sort-Object -Unique
        foreach ($t in $topics) {
            $starts = Get-LogStart $t
            foreach ($key in ($state.committed.Keys | Where-Object { $_ -like "${t}:*" } | Sort-Object)) {
                $committed = $state.committed[$key]
                $logStart = $starts[$key]
                $status = if ($committed -eq '-') { 'MISSING' } elseif ([long]$committed -lt $logStart) { 'LOST' } else { 'OK' }
                [pscustomobject]@{ Group = $g; Partition = $key; Committed = $committed; LogStart = $logStart; Members = $state.members; Status = $status }
            }
        }
    }
    $rows | Format-Table -AutoSize | Out-String -Width 200
    $bad = @($rows | Where-Object Status -ne 'OK')
    if ($bad.Count -gt 0) {
        Write-Output "$($bad.Count) partition(s) need attention. LOST: records below the log start were deleted unread; the consumer refuses the partition until Reset -AcknowledgeLoss. MISSING: the group has no saved position; the service decides from its consumer_start records."
        exit 1
    } elseif (@($rows).Count -eq 0) {
        Write-Output 'No committed positions found.'
        exit 1
    } else {
        Write-Output 'Every committed position is within retained data.'
    }
    return
}

# Reset
if (-not $Group -or -not $Topic -or $Topic -notmatch '^[A-Za-z0-9._-]{1,200}$' -or $Partition -lt 0) {
    throw 'Reset needs -Group, -Topic and -Partition of one refused partition'
}
if (-not $AcknowledgeLoss) { throw 'Reset moves past deleted records: pass -AcknowledgeLoss to confirm they are lost' }
if (-not $Note -or $Note.Length -gt 200) { throw 'Reset needs a -Note of 1-200 characters naming the recovery runbook used' }
$key = "${Topic}:$Partition"
$state = Get-Committed $Group
if ($state.members -ne 'none') { throw "Group $Group still has active members: stop its service first" }
$logStart = (Get-LogStart $Topic)[$key]
if ($null -eq $logStart) { throw "No partition $key" }
$committed = $state.committed[$key]
$lost = if ($committed -and $committed -ne '-' -and [long]$committed -lt $logStart) { "offsets $committed..$($logStart - 1)" } else { 'an unknown range (no saved position)' }
Write-Output "Group $Group partition $key`: committed '$committed', log start $logStart. Records lost: $lost."
Write-Output 'A lost workflow message leaves its aggregate''s later messages parked. After the reset, run messaging-quarantine.ps1 -Mode Parked, then Resend or AcknowledgeLost per stream (scripts/README.md, Consumer positions).'
if (-not $Confirm) {
    Write-Output "Dry run: would move $Group on $key to offset $logStart. Pass -Confirm."
    return
}
# kafka-consumer-groups can print an error and still exit 0, so the result is read back, never assumed.
$reset = Invoke-Kafka kafka-consumer-groups.sh @('--reset-offsets', '--to-earliest', '--group', $Group, '--topic', $key, '--execute') | Out-String
if ($reset -match '(?i)error|exception') { throw "Offset reset failed:`n$reset" }
$after = (Get-Committed $Group).committed[$key]
if ($after -ne "$logStart") { throw "Reset not applied: committed '$after', expected $logStart" }
Write-Output "Reset $Group on $key to $logStart (loss acknowledged: $Note). Restart the service; the partition resumes from there."
