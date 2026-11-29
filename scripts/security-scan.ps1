param([Parameter(Mandatory)][string]$ComposeProject)

$ErrorActionPreference = 'Stop'
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$output = Join-Path $root '.cache/security'
New-Item -ItemType Directory -Force -Path $output | Out-Null

# Trivy 0.76.2, pinned to the official registry digest. No Docker socket or credentials are mounted.
$scanner = 'ghcr.io/aquasecurity/trivy@sha256:8f6bb947dbc528902e11f2f5be52f7b519f6a39d5d148f41166f2040499768fb'
$scanArgs = @(
    '--scanners', 'vuln', '--severity', 'HIGH,CRITICAL', '--exit-code', '1',
    '--format', 'json', '--list-all-pkgs', '--offline-scan', '--no-progress'
)
$cacheMount = 'ticket-booking-trivy-cache:/root/.cache/trivy'
$modules = @('booking', 'inventory', 'payment', 'payment-simulator', 'reporting')
$failed = $false

$dependencies = Join-Path $output 'dependencies'
New-Item -ItemType Directory -Force -Path $dependencies | Out-Null
foreach ($module in $modules) {
    $jars = @(Get-ChildItem -LiteralPath (Join-Path $root "services/$module/target") -Filter '*-SNAPSHOT.jar')
    if ($jars.Count -ne 1) { throw "Build exactly one executable for $module before scanning" }
    Copy-Item -LiteralPath $jars[0].FullName -Destination (Join-Path $dependencies "$module.jar")
}

$dependencyReport = Join-Path $output 'dependencies.json'
if (Test-Path -LiteralPath $dependencyReport) { Remove-Item -LiteralPath $dependencyReport }
docker run --rm -v "${dependencies}:/scan:ro" -v "${output}:/reports" -v $cacheMount `
    $scanner rootfs @scanArgs --output /reports/dependencies.json /scan
if ($LASTEXITCODE -ne 0) { $failed = $true }
if (-not (Test-Path -LiteralPath $dependencyReport)) { throw 'Dependency scanner produced no report' }

$report = Get-Content -LiteralPath $dependencyReport -Raw | ConvertFrom-Json -Depth 100
$paths = @($report.Results | ForEach-Object { $_.Packages | ForEach-Object FilePath })
foreach ($module in $modules) {
    if (@($paths | Where-Object { $_ -like "$module.jar/*" }).Count -eq 0) {
        throw "Scanner did not identify runtime packages for $module"
    }
}

$images = @(docker compose --project-directory $root -p $ComposeProject --profile app images --quiet |
    Sort-Object -Unique)
if ($LASTEXITCODE -ne 0 -or $images.Count -eq 0) {
    throw 'Build and start the disposable Compose stack before scanning images'
}
$images = @($images | ForEach-Object {
    if ($_ -match '^[a-f0-9]{64}$') { "sha256:$_" } else { $_ }
})
$images | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $output 'images.json')

for ($index = 0; $index -lt $images.Count; $index++) {
    $archive = Join-Path $output "image-$index.tar"
    $imageReport = Join-Path $output "image-$index.json"
    # A failed replacement must never leave an older image's report under the current index.
    if (Test-Path -LiteralPath $imageReport) { Remove-Item -LiteralPath $imageReport }
    try {
        docker image save --output $archive $images[$index]
        if ($LASTEXITCODE -ne 0) { throw 'Image export failed' }
        docker run --rm -v "${output}:/reports" -v $cacheMount $scanner image @scanArgs `
            --input "/reports/image-$index.tar" --output "/reports/image-$index.json"
        if ($LASTEXITCODE -ne 0) { $failed = $true }
        if (-not (Test-Path -LiteralPath $imageReport)) { throw 'Image scanner produced no report' }
        $imageResult = Get-Content -LiteralPath $imageReport -Raw | ConvertFrom-Json -Depth 100
        if (@($imageResult.Results | ForEach-Object Packages | Where-Object { $_ }).Count -eq 0) {
            throw 'Image scanner did not identify any installed packages'
        }
    } finally {
        # Remove only the generated archive, including a partial export if Docker failed.
        if (Test-Path -LiteralPath $archive) { Remove-Item -LiteralPath $archive }
    }
}

if ($failed) {
    throw 'Security scan has findings or an operational failure; review .cache/security/*.json'
}
Write-Output 'Dependency and running-stack image scans passed for HIGH/CRITICAL findings.'
