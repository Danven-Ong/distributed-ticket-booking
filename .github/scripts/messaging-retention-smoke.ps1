# Messaging retention against a running disposable stack whose services run cleanup on a short interval
# (MESSAGING_CLEANUP_INTERVAL). Ages published outbox rows and stream-tagged receipts past their windows in every
# service database, then requires cleanup to delete exactly those, raise each stream's pruned-through watermark to
# the highest pruned sequence and keep every stream position. Also checks that no workflow topic lets a record outlive
# the 15-day receipt window (retention plus segment roll). Disposable stacks only: it rewrites timestamps.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [int]$TimeoutSeconds = 90
)
$ErrorActionPreference = 'Stop'
$databases = @(
    @{ service = 'postgres'; user = $env:POSTGRES_USER ?? 'ticket_booking'; db = $env:POSTGRES_DB ?? 'ticket_booking'; receipts = $true }
    @{ service = 'inventory-db'; user = 'inventory'; db = 'inventory'; receipts = $true }
    @{ service = 'payment-db'; user = 'payment'; db = 'payment'; receipts = $true }
    @{ service = 'reporting-db'; user = 'reporting'; db = 'reporting'; receipts = $false }
)

function Invoke-Sql($target, [string]$sql) {
    $container = docker compose -p $ComposeProject ps -q $target.service
    if (-not $container) { throw "No running $($target.service) container in project $ComposeProject" }
    $out = docker exec $container psql -X -qAt -v ON_ERROR_STOP=1 -U $target.user -d $target.db -c $sql
    if ($LASTEXITCODE -ne 0) { throw "SQL failed on $($target.service): $sql" }
    return $out
}

$kafka = docker compose -p $ComposeProject ps -q kafka
foreach ($topic in 'catalog.publications.v1', 'inventory.catalog-results.v1', 'inventory.commands.v1', 'inventory.results.v1', 'payment.commands.v1', 'payment.results.v1') {
    $config = docker exec $kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --command-config /tmp/admin.properties `
        --entity-type topics --entity-name $topic --describe --all
    if ($LASTEXITCODE -ne 0) { throw "Could not describe $topic" }
    $value = { param($key) [long](($config | Select-String -Pattern "^\s*$key=(\d+)").Matches[0].Groups[1].Value) }
    $life = (& $value 'retention.ms') + (& $value 'segment.ms')
    if ($life -gt 14 * 86400000) { throw "$topic records can live $($life / 86400000) days, beyond the 15-day receipt window" }
}
Write-Output 'Workflow topics: retention plus segment roll at most 14 days'

$results = foreach ($target in $databases) {
    $positions = [long](Invoke-Sql $target ($target.receipts ? 'SELECT count(*) FROM messaging.stream_position' : 'SELECT 0'))
    $outbox = [long](Invoke-Sql $target "WITH aged AS (UPDATE messaging.outbox SET published_at=published_at-interval '22 days' WHERE published_at IS NOT NULL RETURNING 1) SELECT count(*) FROM aged")
    $expected = @()
    if ($target.receipts) {
        $expected = @(Invoke-Sql $target 'SELECT producer||''|''||aggregate_id||''|''||max(sequence) FROM messaging.receipt WHERE producer IS NOT NULL GROUP BY producer,aggregate_id')
        $aged = [long](Invoke-Sql $target "WITH aged AS (UPDATE messaging.receipt SET processed_at=processed_at-interval '16 days' WHERE producer IS NOT NULL RETURNING 1) SELECT count(*) FROM aged")
        if ($aged -eq 0) { throw "$($target.service) has no stream-tagged receipts; run the checkout smoke first" }
    }
    if ($outbox -eq 0) { throw "$($target.service) has no published outbox rows to prune" }
    [pscustomobject]@{ target = $target; positions = $positions; outbox = $outbox; expected = $expected }
}

$until = (Get-Date).AddSeconds($TimeoutSeconds)
foreach ($r in $results) {
    $left = "SELECT (SELECT count(*) FROM messaging.outbox WHERE published_at<now()-interval '21 days')" +
        ($r.target.receipts ? "+(SELECT count(*) FROM messaging.receipt WHERE producer IS NOT NULL AND processed_at<now()-interval '15 days')" : '')
    do { $remaining = [long](Invoke-Sql $r.target $left); if ($remaining) { Start-Sleep -Seconds 1 } } while ($remaining -and (Get-Date) -lt $until)
    if ($remaining) { throw "$($r.target.service): cleanup left $remaining expired row(s)" }
    if ($r.target.receipts) {
        $now = [long](Invoke-Sql $r.target 'SELECT count(*) FROM messaging.stream_position')
        if ($now -lt $r.positions) { throw "$($r.target.service): stream positions were deleted ($($r.positions) -> $now)" }
        foreach ($line in $r.expected) {
            $producer, $aggregate, $through = $line -split '\|'
            $mark = [long](Invoke-Sql $r.target "SELECT receipts_pruned_through FROM messaging.stream_position WHERE producer='$producer' AND aggregate_id='$aggregate'")
            if ($mark -lt [long]$through) { throw "$($r.target.service): $producer/$aggregate watermark $mark below pruned sequence $through" }
        }
    }
    Write-Output "$($r.target.service): pruned $($r.outbox) published outbox row(s)$(if ($r.target.receipts) { " and receipts of $($r.expected.Count) stream(s); watermarks set, $($r.positions) stream position(s) kept" })"
}
