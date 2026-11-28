param(
 [Parameter(Mandatory)][ValidateSet('Snapshot','Verify')][string]$Mode,
 [Parameter(Mandatory)][string]$BookingContainer,
 [Parameter(Mandatory)][string]$PaymentContainer,
 [Parameter(Mandatory)][string]$File,
 [string]$BookingDatabase='ticket_booking',
 [string]$BookingUser='ticket_booking',
 [string]$PaymentDatabase='payment',
 [string]$PaymentUser='payment',
 [int]$TimeoutSeconds=120
)
# Read-only evidence for the Booking-Payment financial-driver cutover. Snapshot before upgrading the stopped
# HTTP-era Booking/Payment; Verify after the Kafka release starts. Nothing here writes to either database.
$ErrorActionPreference='Stop'
$OutputEncoding=[Text.UTF8Encoding]::new($false)
function Invoke-Read([string]$Container,[string]$Database,[string]$User,[string]$Sql) {
 $result=@("BEGIN READ ONLY;`n$Sql`nCOMMIT;" | docker exec -i $Container psql -X -qAt -v ON_ERROR_STOP=1 -U $User -d $Database)
 if($LASTEXITCODE -ne 0) { throw 'Read-only query failed' }
 return (($result | Where-Object { $_ -notin @('BEGIN','COMMIT') }) -join "`n").Trim()
}
function Get-Unresolved {
 Invoke-Read $BookingContainer $BookingDatabase $BookingUser @'
SELECT COALESCE(json_agg(json_build_object('id',id,'checkout',checkout_id,'phase',phase,'payment',payment_id,
  'refund',refund_command_id,'paymentSent',to_jsonb(r)->'payment_sent_at','refundSent',to_jsonb(r)->'refund_sent_at',
  'attention',action_required) ORDER BY id),'[]')
FROM booking.payment_request r WHERE phase<>'DONE';
'@ | ConvertFrom-Json
}
function Get-Attempts([string[]]$Checkouts) {
 if($Checkouts.Count -eq 0) { return @{} }
 $ids=($Checkouts | ForEach-Object { "'$([guid]$_)'" }) -join ','
 $rows=Invoke-Read $PaymentContainer $PaymentDatabase $PaymentUser @"
SELECT COALESCE(json_object_agg(checkout_id,n),'{}') FROM (SELECT checkout_id,count(*) n FROM payment.attempt
 WHERE checkout_id IN ($ids) GROUP BY checkout_id) x;
"@
 return $rows | ConvertFrom-Json -AsHashtable
}
if($Mode -eq 'Snapshot') {
 $unresolved=@(Get-Unresolved)
 $attempts=Get-Attempts @($unresolved | ForEach-Object checkout | Sort-Object -Unique)
 [ordered]@{ takenAtUtc=[DateTime]::UtcNow.ToString('o'); unresolved=$unresolved; attempts=$attempts } |
  ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $File -Encoding utf8
 Write-Output "Snapshot: $($unresolved.Count) unresolved payment requests across $($attempts.Count) checkouts"
 return
}
$before=Get-Content -LiteralPath $File -Raw | ConvertFrom-Json -AsHashtable
$ids=@($before.unresolved | ForEach-Object { $_.id })
$deadline=[DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
do {
 $now=@(Get-Unresolved | Where-Object { $ids -contains $_.id })
 # Every migrated request must have had its original command re-sent over Kafka before status queries.
 $unsent=@($now | Where-Object { ($_.phase -eq 'HANDOFF' -and -not $_.paymentSent) -or ($_.phase -eq 'REFUND' -and -not $_.refundSent) })
 if($unsent.Count -eq 0 -and $now.Count -eq 0) { break }
 Start-Sleep -Seconds 2
} while([DateTime]::UtcNow -lt $deadline)
$after=Get-Attempts @($before.attempts.Keys + @($before.unresolved | ForEach-Object { $_.checkout }) | Sort-Object -Unique)
$violations=@()
foreach($group in @($before.unresolved | Group-Object checkout)) {
 # A checkout may gain one attempt only for a request Payment never accepted over HTTP.
 $allowed=[int]$before.attempts[$group.Name] + @($group.Group | Where-Object { $_.phase -eq 'HANDOFF' -and -not $_.payment }).Count
 if([int]$after[$group.Name] -gt $allowed) { $violations+="checkout $($group.Name): $($after[$group.Name]) attempts, at most $allowed allowed" }
}
$result=[ordered]@{
 migrated=$ids.Count; stillUnresolved=$now.Count; unsent=$unsent.Count
 attention=@($now | Where-Object attention).Count; duplicateAttempts=$violations
}
$result | ConvertTo-Json -Depth 4
if($violations.Count -gt 0) { throw 'Cutover created more attempts than the migrated commands allow' }
if($unsent.Count -gt 0) { throw 'Some migrated requests never had their Kafka command sent' }
if($now.Count -gt 0) { Write-Warning 'Migrated requests are still converging (provider outcome pending or action required); rerun Verify' }
