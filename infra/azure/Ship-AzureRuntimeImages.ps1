param(
    [Parameter(Mandatory = $true)]
    [string]$RuntimeComposePath,
    [string]$HostName = "alphaprocreener-dev",  # ssh alias from ~/.ssh/config (HostName = the VM public IP); no address in the repository
    [string]$UserName = "azuredev",
    [string]$SshKeyPath = "$HOME\.ssh\alphaprocreener-dev",
    [string]$KnownHostsPath = "$HOME\.ssh\known_hosts",
    [string]$RemoteArchive = "/data/runtime/restore/runtime-images.tar"
)

$ErrorActionPreference = "Stop"
foreach ($path in @($RuntimeComposePath, $SshKeyPath, $KnownHostsPath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required image-transfer input does not exist: $path"
    }
}

$compose = Get-Content -LiteralPath $RuntimeComposePath -Raw |
    ConvertFrom-Json
$images = @(
    $compose.services.PSObject.Properties.Value |
        ForEach-Object { $_.image } |
        Sort-Object -Unique
)
if (-not $images -or $images.Where({ $_ -notmatch '^sha256:[0-9a-f]{64}$' })) {
    throw "Runtime Compose must reference only immutable sha256 image IDs"
}

foreach ($image in $images) {
    $actual = (& docker image inspect $image --format "{{.Id}}").Trim()
    if ($LASTEXITCODE -ne 0 -or $actual -ne $image) {
        throw "Local runtime image is missing or changed: $image"
    }
}

$archive = Join-Path $env:TEMP (
    "alphaprocreener-runtime-images-{0}.tar" -f [Guid]::NewGuid()
)
$sshOptions = @(
    "-i", $SshKeyPath,
    "-o", "BatchMode=yes",
    "-o", "StrictHostKeyChecking=yes",
    "-o", "UserKnownHostsFile=$KnownHostsPath"
)
try {
    & docker image save --output $archive @images
    if ($LASTEXITCODE -ne 0) {
        throw "Could not save the frozen local runtime images"
    }
    & scp @sshOptions $archive "${UserName}@${HostName}:$RemoteArchive"
    if ($LASTEXITCODE -ne 0) {
        throw "Could not transfer the frozen runtime image archive"
    }
    & ssh @sshOptions "${UserName}@${HostName}" `
        "sudo docker image load --input '$RemoteArchive'"
    if ($LASTEXITCODE -ne 0) {
        throw "Could not load frozen runtime images on Azure"
    }
    foreach ($image in $images) {
        $remote = (
            & ssh @sshOptions "${UserName}@${HostName}" `
                "sudo docker image inspect '$image' --format '{{.Id}}'"
        ).Trim()
        if ($LASTEXITCODE -ne 0 -or $remote -ne $image) {
            throw "Azure runtime image is missing or changed: $image"
        }
    }
    & ssh @sshOptions "${UserName}@${HostName}" `
        "rm -f '$RemoteArchive'"
    if ($LASTEXITCODE -ne 0) {
        throw "Runtime images loaded, but the remote transfer archive remains"
    }
} finally {
    Remove-Item -LiteralPath $archive -Force -ErrorAction SilentlyContinue
}

[pscustomobject]@{
    Status = "AZURE_RUNTIME_IMAGES_LOADED"
    Images = $images
} | ConvertTo-Json -Depth 4 -Compress
