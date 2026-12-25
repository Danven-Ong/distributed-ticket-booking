# Publishes the service images of a built Compose project: each under its commit first, then under "main".
# A failed push therefore leaves "main" on the last complete set.
param(
    [Parameter(Mandatory)][string]$ComposeProject,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{40}$')][string]$Commit,
    [string]$Registry = 'ghcr.io/danven-ong/distributed-ticket-booking'
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

# Compose service -> published name
$images = [ordered]@{
    app = 'booking'; inventory = 'inventory'; payment = 'payment'; simulator = 'payment-simulator'; reporting = 'reporting'
}
$tag = "sha-$($Commit.Substring(0, 7))"

function Test-Published([string]$Image) {
    $PSNativeCommandUseErrorActionPreference = $false
    docker buildx imagetools inspect $Image *> $null
    $LASTEXITCODE -eq 0
}

foreach ($service in $images.Keys) {
    $image = "$Registry/$($images[$service]):$tag"
    # A commit's image never changes, so rerunning the job keeps what the first run published.
    if (Test-Published $image) { Write-Output "Already published: $image"; continue }
    docker tag "$ComposeProject-${service}:latest" $image
    # GHCR can refuse the first upload to a new package and accept the next one.
    for ($try = 1; ; $try++) {
        try { docker push --quiet $image; break }
        catch {
            if ($try -eq 3) { throw }
            Write-Output "Upload failed (try $try of 3), trying again in 10 seconds: $image"
            Start-Sleep -Seconds 10
        }
    }
}

$newest = (git ls-remote origin refs/heads/main) -split '\s' | Select-Object -First 1
if ($newest -ne $Commit) {
    Write-Output "main has moved on to $newest; leaving the main tags alone."
    exit 0
}
foreach ($name in $images.Values) {
    docker buildx imagetools create --prefer-index=false --tag "$Registry/${name}:main" "$Registry/${name}:$tag"
}
Write-Output "Published $($images.Count) images as $tag and main."
