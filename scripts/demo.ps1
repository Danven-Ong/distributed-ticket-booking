# Demo against a running stack (docker compose --profile app up): activates Inventory on a
# fresh install, publishes the demo concert, then buys and cancels a ticket. Safe to rerun.
param([string]$EnvFile = (Join-Path $PSScriptRoot '../.env'))
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')

# Same rule as Compose: values already in the environment win over .env.
if (-not (Test-Path $EnvFile)) { throw "Missing $EnvFile; copy .env.example first" }
foreach ($line in Get-Content $EnvFile) {
    if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' -and -not [Environment]::GetEnvironmentVariable($Matches[1])) {
        Set-Item "env:$($Matches[1])" $Matches[2]
    }
}

$booking = docker compose --profile app ps -q postgres
$inventory = docker compose --profile app ps -q inventory-db
if (-not $booking -or -not $inventory) { throw 'Start the stack first: docker compose --profile app up --build --detach --wait' }

$active = 'SELECT active FROM inventory.authority WHERE singleton;' |
    docker exec -i $inventory psql -X -qAt -U inventory -d inventory
if ($LASTEXITCODE -ne 0) { throw 'Could not read Inventory activation' }
if ($active -ne 't') {
    ./scripts/m4-cutover/inventory-cutover.ps1 -Mode Activate -Quiesced -BookingContainer $booking -InventoryContainer $inventory | Out-Null
    Write-Output 'Fresh install: Inventory activated as the seat allocator.'
}

./.github/scripts/catalog-smoke.ps1
./.github/scripts/checkout-smoke.ps1 -CancelAfterPurchase
