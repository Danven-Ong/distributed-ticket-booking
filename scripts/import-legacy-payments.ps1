param([string]$ExportPath = '.cache/legacy-payments.json')
$ErrorActionPreference = 'Stop'
# Booking must remain stopped until this import verifies, then its forward V6 migration may run.
$raw = Get-Content -LiteralPath $ExportPath -Raw
$rows = $raw | ConvertFrom-Json
$settings = @{}
foreach ($line in Get-Content -LiteralPath .env) {
    if ($line -match '^([A-Z_]+)=(.*)$') { $settings[$matches[1]] = $matches[2] }
}
$token = if ($settings.ContainsKey('SIMULATOR_TOKEN')) { $settings['SIMULATOR_TOKEN'] } else { 'local-simulator-only' }
$port = if ($settings.ContainsKey('SIMULATOR_PORT')) { $settings['SIMULATOR_PORT'] } else { '8081' }
foreach ($row in $rows) {
    $payment = [guid]::Parse($row.payment_id)
    if ($row.status -notin @('DECLINED','SUCCEEDED','REFUNDED')) { throw 'Resolve unknown legacy payments before cutover' }
    $observed = Invoke-RestMethod "http://localhost:$port/payments/$payment" -Headers @{ Authorization = "Bearer $token" }
    if ($observed.id -ne $payment.ToString() -or $observed.status -ne $row.status -or
        $observed.amountMinor -ne $row.amount_minor -or $observed.currency -ne $row.currency) {
        throw "Provider binding/outcome mismatch for $payment; import stopped"
    }
}
$template = Get-Content -LiteralPath services/payment/ops/import-legacy.sql -Raw
$sql = $template.Replace('__LEGACY_JSON__', $raw.Replace("'", "''"))
$sql | docker compose exec -T payment-db sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
if ($LASTEXITCODE -ne 0) { throw 'Legacy financial import failed; do not start booking' }
$markers = @('BEGIN;', 'CREATE TABLE IF NOT EXISTS booking.payment_cutover_verified(payment_id UUID PRIMARY KEY);')
foreach ($row in $rows) {
    $id = [guid]::Parse($row.payment_id).ToString()
    $markers += "INSERT INTO booking.payment_cutover_verified VALUES ('$id') ON CONFLICT DO NOTHING;"
}
$markers += 'COMMIT;'
$markers -join "`n" | docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
if ($LASTEXITCODE -ne 0) { throw 'Cutover marker failed; do not start booking' }
Write-Output 'Legacy payments imported and verified under payment ownership; provider IDs and outcomes preserved.'
