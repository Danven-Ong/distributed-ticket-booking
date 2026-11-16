param([string]$BookingBase='http://localhost:8080',[string]$InventoryBase='http://localhost:8083',
      [guid]$OccurrenceId='00000000-0000-0000-0000-000000000001')
$ErrorActionPreference='Stop'
if(-not $env:CATALOG_OPERATOR_TOKEN -or -not $env:INVENTORY_READ_TOKEN) { throw 'Supply operator/read credentials in the environment' }
$eventId=$OccurrenceId.ToString()
$url="$BookingBase/internal/v1/catalog/publications/$eventId"
$headers=@{Authorization="Bearer $env:CATALOG_OPERATOR_TOKEN"}
$unauthorized=Invoke-WebRequest $url -SkipHttpErrorCheck
if($unauthorized.StatusCode -ne 401) { throw 'Publication endpoint allowed unauthenticated access' }
$publication=Invoke-RestMethod $url -Method Post -Headers $headers
$until=[DateTime]::UtcNow.AddSeconds(40)
do {
    $publication=Invoke-RestMethod $url -Headers $headers
    if($publication.status -eq 'INVENTORY_READY') { break }
    if($publication.status -ne 'PUBLISHING') { throw "Publication rejected: $($publication.reason)" }
    Start-Sleep -Milliseconds 250
} while([DateTime]::UtcNow -lt $until)
if($publication.status -ne 'INVENTORY_READY') { throw 'Readiness did not complete within 40 seconds' }
$installed=Invoke-RestMethod "$InventoryBase/internal/v1/catalog/$eventId" -Headers @{Authorization="Bearer $env:INVENTORY_READ_TOKEN"}
if($installed.version -ne $publication.version -or $installed.contentHash -ne $publication.contentHash) { throw 'Installed catalog binding differs' }
$replay=Invoke-RestMethod $url -Method Post -Headers $headers
if($replay.contentHash -ne $publication.contentHash) { throw 'Publication replay changed terms' }
Write-Output 'Catalog smoke passed: operator -> Booking outbox -> secured Kafka -> Inventory -> matching readiness.'
