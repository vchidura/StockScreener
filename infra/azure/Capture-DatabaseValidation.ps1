param(
    [Parameter(Mandatory = $true)]
    [string]$OutputPath,
    [string]$EnvFile,
    [string]$DatabaseName = "stocks_realtime_v2",
    [string]$PsqlPath = "C:\Program Files\PostgreSQL\17\bin\psql.exe"
)

$ErrorActionPreference = "Stop"
if (-not $EnvFile) {
    $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    $repositoryRoot = Split-Path -Parent (Split-Path -Parent $scriptDir)
    $EnvFile = Join-Path $repositoryRoot "backend\.env"
}
foreach ($path in @($EnvFile, $PsqlPath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required database-validation input does not exist: $path"
    }
}
if ($DatabaseName -ne "stocks_realtime_v2") {
    throw "Refusing to validate unexpected database $DatabaseName"
}

$settings = @{}
Get-Content -LiteralPath $EnvFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
        $settings[$matches[1].Trim()] = (
            $matches[2].Trim().Trim('"').Trim("'")
        )
    }
}
foreach ($name in @(
    "DB_HOST",
    "DB_PORT",
    "POSTGRES_ADMIN_USER",
    "POSTGRES_ADMIN_PASSWORD"
)) {
    if (-not [string]$settings[$name]) {
        throw "Required database setting is missing: $name"
    }
}

$sql = @"
SELECT json_build_object(
  'database_bytes', pg_database_size(current_database()),
  'advanced_options_flow_package_evidence',
    (SELECT COUNT(*) FROM rt.advanced_options_flow_package_evidence),
  'detector_event_inputs',
    (SELECT COUNT(*) FROM rt.detector_event_inputs)
)::text;
"@
$previousPassword = $env:PGPASSWORD
try {
    $env:PGPASSWORD = $settings["POSTGRES_ADMIN_PASSWORD"]
    $result = & $PsqlPath `
        --host $settings["DB_HOST"] `
        --port $settings["DB_PORT"] `
        --username $settings["POSTGRES_ADMIN_USER"] `
        --dbname $DatabaseName `
        --tuples-only `
        --no-align `
        --set ON_ERROR_STOP=1 `
        --command $sql
    if ($LASTEXITCODE -ne 0) {
        throw "Database validation query failed with exit code $LASTEXITCODE"
    }
} finally {
    $env:PGPASSWORD = $previousPassword
}

$json = $result.Trim()
$null = $json | ConvertFrom-Json
[System.IO.File]::WriteAllText(
    $OutputPath,
    $json + "`n",
    (New-Object System.Text.UTF8Encoding($false))
)
$json
