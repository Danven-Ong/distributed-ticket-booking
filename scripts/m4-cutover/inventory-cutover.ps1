param(
 [Parameter(Mandatory)][ValidateSet('Import','VerifySource','Activate')][string]$Mode,
 [Parameter(Mandatory)][string]$InventoryContainer,
 [string]$InventoryDatabase='inventory',
 [string]$InventoryUser='inventory',
 [string]$BookingContainer,
 [string]$BookingDatabase='ticket_booking',
 [string]$BookingUser='ticket_booking',
 [string]$PlanFile,
 [Parameter(Mandatory)][switch]$Quiesced
)
$ErrorActionPreference='Stop'
$OutputEncoding=[Text.UTF8Encoding]::new($false)
if(-not $Quiesced) { throw 'Stop all customer mutations, old application processes and workers first' }
function Invoke-Store([string]$Container,[string]$Database,[string]$User,[string]$Sql) {
 if([string]::IsNullOrWhiteSpace($Container)) { throw 'Explicit database container required' }
 $result=@($Sql | docker exec -i $Container psql -X -qAt -v ON_ERROR_STOP=1 -U $User -d $Database)
 if($LASTEXITCODE -ne 0) { throw "Cutover $Mode failed; transaction rolled back" }
 return ($result -join "`n").Trim()
}
if($Mode -eq 'Activate') {
 $proof=Invoke-Store $BookingContainer $BookingDatabase $BookingUser @'
DO $$ BEGIN
 IF to_regclass('booking.seat_inventory') IS NOT NULL OR to_regclass('booking.legacy_seat_inventory') IS NULL THEN RAISE EXCEPTION 'Upgrade Booking to V10 before activation'; END IF;
 IF EXISTS(SELECT 1 FROM booking.hold) AND to_regclass('booking.inventory_cutover_verified') IS NULL THEN RAISE EXCEPTION 'Verified import marker required'; END IF;
END $$;
SELECT CASE WHEN to_regclass('booking.inventory_cutover_verified') IS NULL THEN 'EMPTY' ELSE 'IMPORTED' END;
'@
 if($proof -eq 'EMPTY') {
  $empty=Invoke-Store $BookingContainer $BookingDatabase $BookingUser 'SELECT NOT EXISTS(SELECT 1 FROM booking.hold) AND NOT EXISTS(SELECT 1 FROM booking.legacy_seat_inventory WHERE hold_id IS NOT NULL OR booking_id IS NOT NULL);'
  if($empty -ne 't') { throw 'Source is not empty' }
  $sql=@'
BEGIN;
DO $$ BEGIN IF EXISTS(SELECT 1 FROM inventory.hold) OR EXISTS(SELECT 1 FROM inventory.operation) OR EXISTS(SELECT 1 FROM inventory.authority WHERE manifest_hash IS NOT NULL) THEN RAISE EXCEPTION 'Target is not fresh'; END IF; END $$;
UPDATE inventory.authority SET active=TRUE WHERE singleton;
COMMIT;
'@
  $null=Invoke-Store $InventoryContainer $InventoryDatabase $InventoryUser $sql
 } else {
  $hash=Invoke-Store $BookingContainer $BookingDatabase $BookingUser 'SELECT manifest_hash FROM booking.inventory_cutover_verified WHERE singleton AND verified;'
  if($hash -notmatch '^[a-f0-9]{64}$') { throw 'Invalid verified manifest hash' }
  $sql=@'
BEGIN;
UPDATE inventory.authority SET active=TRUE WHERE singleton AND manifest_hash='__HASH__';
DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM inventory.authority WHERE active AND manifest_hash='__HASH__') THEN RAISE EXCEPTION 'Target manifest mismatch'; END IF; END $$;
COMMIT;
'@
  $null=Invoke-Store $InventoryContainer $InventoryDatabase $InventoryUser $sql.Replace('__HASH__',$hash)
 }
 Write-Output 'Inventory is the sole active allocator. Start only the upgraded Booking application.'
 exit
}
if(-not $PlanFile) { throw 'Explicit reviewed PlanFile required' }
$plan=Get-Content -LiteralPath $PlanFile -Raw
# Preserve BIGINT amounts without a PowerShell JSON round trip.
$copy=$plan.Replace('\','\\').Replace("`t",'\t').Replace("`r",'\r').Replace("`n",'\n')
$script=if($Mode -eq 'Import') {'import-inventory.sql'} else {'verify-inventory-source.sql'}
$body=Get-Content -LiteralPath (Join-Path $PSScriptRoot $script) -Raw
$sql="BEGIN; SET LOCAL TIME ZONE 'UTC'; CREATE TEMP TABLE cutover_plan(document JSONB);`nCOPY cutover_plan FROM STDIN;`n$copy`n\.`n$body`nCOMMIT;"
if($Mode -eq 'Import') { $null=Invoke-Store $InventoryContainer $InventoryDatabase $InventoryUser $sql }
else {
 $hash=([System.Text.Json.JsonDocument]::Parse($plan)).RootElement.GetProperty('sourceHash').GetString()
 if($hash -notmatch '^[a-f0-9]{64}$') { throw 'Invalid manifest hash' }
 $target=Invoke-Store $InventoryContainer $InventoryDatabase $InventoryUser "SELECT NOT active AND manifest_hash='$hash' FROM inventory.authority WHERE singleton;"
 if($target -ne 't') { throw 'Import the matching inactive target before fencing the source' }
 $null=Invoke-Store $BookingContainer $BookingDatabase $BookingUser $sql
}
Write-Output "$Mode completed. Inventory remains inactive until explicit Activate after the Booking upgrade."
