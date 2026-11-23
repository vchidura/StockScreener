param(
    [string]$SourceEnvFile,
    [string]$DeploymentEnvFile = (
        Join-Path $HOME ".config\alphaprocreener-dev\deployment.env"
    )
)

$ErrorActionPreference = "Stop"
if (-not $SourceEnvFile) {
    $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    $repositoryRoot = Split-Path -Parent (Split-Path -Parent $scriptDir)
    $SourceEnvFile = Join-Path $repositoryRoot "backend\.env"
}
foreach ($path in @($SourceEnvFile, $DeploymentEnvFile)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required provider-secret input does not exist: $path"
    }
}

function Read-DotEnv {
    param([Parameter(Mandatory = $true)][string]$Path)

    $values = @{}
    Get-Content -LiteralPath $Path | ForEach-Object {
        if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
            $values[$matches[1].Trim()] = (
                $matches[2].Trim().Trim('"').Trim("'")
            )
        }
    }
    return $values
}

$source = Read-DotEnv -Path $SourceEnvFile
$deployment = Read-DotEnv -Path $DeploymentEnvFile
foreach ($name in @("POLYGON_API_KEY", "FINNHUB_API_KEY")) {
    $value = [string]$source[$name]
    if (-not $value.Trim()) {
        throw "$name is missing from $SourceEnvFile"
    }
    $deployment[$name] = $value
}

$orderedNames = @(
    "POSTGRES_ADMIN_USER",
    "POSTGRES_ADMIN_PASSWORD",
    "POLYGON_API_KEY",
    "FINNHUB_API_KEY"
)
foreach ($name in $orderedNames) {
    if (-not [string]$deployment[$name]) {
        throw "$name is missing from $DeploymentEnvFile"
    }
}
$content = @(
    $orderedNames | ForEach-Object { "$_=$($deployment[$_])" }
) -join "`n"
[System.IO.File]::WriteAllText(
    $DeploymentEnvFile,
    $content + "`n",
    (New-Object System.Text.UTF8Encoding($false))
)

[pscustomobject]@{
    Status = "AZURE_PROVIDER_SECRETS_SYNCHRONIZED"
    Keys = @("POLYGON_API_KEY", "FINNHUB_API_KEY")
} | ConvertTo-Json -Compress
