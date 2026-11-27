param(
    [Parameter(Mandatory)][string]$BookingContainer,
    [Parameter(Mandatory)][string]$BookingDatabase,
    [Parameter(Mandatory)][string]$BookingUser,
    [Parameter(Mandatory)][string]$PaymentContainer,
    [Parameter(Mandatory)][string]$PaymentDatabase,
    [Parameter(Mandatory)][string]$PaymentUser,
    [Parameter(Mandatory)][string]$OutputDirectory
)
$ErrorActionPreference='Stop'
$OutputEncoding=[Text.UTF8Encoding]::new($false)
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
function Export-Store($Container,$Database,$User,$Kind,$Tables) {
    $parts=@($Tables | ForEach-Object { "'$_',COALESCE((SELECT jsonb_agg(to_jsonb(r)) FROM $_ r),'[]'::jsonb)" })
    $sql="BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL TIME ZONE 'UTC'; SELECT jsonb_build_object('schemaVersion',1,'kind','$Kind','exportedAt',clock_timestamp(),'tables',jsonb_build_object($($parts -join ','))); COMMIT;"
    $lines=@($sql | docker exec -i $Container psql -X -qAt -v ON_ERROR_STOP=1 -U $User -d $Database)
    if($LASTEXITCODE -ne 0) { throw "$Kind read-only export failed" }
    $document=($lines -join "`n").Trim()
    $null=$document | ConvertFrom-Json -Depth 100
    $file=Join-Path $OutputDirectory "$Kind.json"
    if(Test-Path -LiteralPath $file) { throw "Refusing to overwrite $file" }
    [IO.File]::WriteAllText([IO.Path]::GetFullPath($file),$document,[Text.UTF8Encoding]::new($false))
    Get-FileHash -LiteralPath $file -Algorithm SHA256 | Select-Object Path,Hash
}
# No accounts, session cookies, password hashes or database credentials are exported.
Export-Store $BookingContainer $BookingDatabase $BookingUser booking @(
    'catalog.event_occurrence','catalog.seat','catalog.publication','booking.hold','booking.hold_seat','booking.seat_inventory',
    'booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request',
    'booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request')
Export-Store $PaymentContainer $PaymentDatabase $PaymentUser payment @(
    'payment.checkout','payment.attempt','payment.command','payment.refund')
Write-Output 'Read-only exports complete. Cross-store consistency requires quiesced writes and workers.'
