param(
    [Parameter(Mandatory)][string]$Container,
    [Parameter(Mandatory)][string]$Database,
    [Parameter(Mandatory)][string]$User,
    [Parameter(Mandatory)][string]$InputDirectory
)
$ErrorActionPreference='Stop'
$OutputEncoding=[Text.UTF8Encoding]::new($false)
if($Database -notmatch '^m4_rehearsal_[a-z0-9_]+$') { throw 'Use an explicitly disposable m4_rehearsal_* database' }
$booking=Get-Content -LiteralPath (Join-Path $InputDirectory 'booking.json') -Raw | ConvertFrom-Json -Depth 100 | ConvertTo-Json -Depth 100 -Compress
$payment=Get-Content -LiteralPath (Join-Path $InputDirectory 'payment.json') -Raw | ConvertFrom-Json -Depth 100 | ConvertTo-Json -Depth 100 -Compress
function Copy-Line([string]$Text) { $Text.Replace('\','\\').Replace("`t",'\t').Replace("`r",'\r').Replace("`n",'\n') }
$script=Get-Content -LiteralPath (Join-Path $PSScriptRoot 'rehearse.sql') -Raw
$sql="BEGIN; CREATE SCHEMA rehearsal; CREATE TABLE rehearsal.source(kind TEXT PRIMARY KEY,document JSONB NOT NULL);`nCOPY rehearsal.source(kind,document) FROM STDIN;`nbooking`t$(Copy-Line $booking)`npayment`t$(Copy-Line $payment)`n\.`n$script`nCOMMIT;"
$sql | docker exec -i $Container psql -X -v ON_ERROR_STOP=1 -U $User -d $Database
if($LASTEXITCODE -ne 0) { throw 'Rehearsal failed; its transaction was rolled back' }
