param(
    [Parameter(Mandatory = $true)]
    [string]$OutputPath,
    [string]$EnvFile,
    [string]$DatabaseName = "stocks_realtime_v2",
    [string]$PgDumpPath = "C:\Program Files\PostgreSQL\17\bin\pg_dump.exe",
    [string]$PgRestorePath = "C:\Program Files\PostgreSQL\17\bin\pg_restore.exe"
)

$ErrorActionPreference = "Stop"
if (-not $EnvFile) {
    $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    $repositoryRoot = Split-Path -Parent (Split-Path -Parent $scriptDir)
    $EnvFile = Join-Path $repositoryRoot "backend\.env"
}
foreach ($path in @($EnvFile, $PgDumpPath, $PgRestorePath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required database-dump input does not exist: $path"
    }
}
if (Test-Path -LiteralPath $OutputPath) {
    throw "Database dump output already exists: $OutputPath"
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
if (
    $settings["DB_NAME"] -and
    $settings["DB_NAME"] -ne $DatabaseName
) {
    throw "Refusing to dump unexpected database $($settings['DB_NAME'])"
}
if ($DatabaseName -ne "stocks_realtime_v2") {
    throw "Refusing to dump unexpected database $DatabaseName"
}

$outputDirectory = Split-Path -Parent $OutputPath
if ($outputDirectory) {
    New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
}
$temporary = "$OutputPath.partial"
$previousPassword = $env:PGPASSWORD
try {
    $env:PGPASSWORD = $settings["POSTGRES_ADMIN_PASSWORD"]
    & $PgDumpPath `
        --host $settings["DB_HOST"] `
        --port $settings["DB_PORT"] `
        --username $settings["POSTGRES_ADMIN_USER"] `
        --dbname $DatabaseName `
        --format custom `
        --compress 6 `
        --no-owner `
        --no-privileges `
        --file $temporary
    if ($LASTEXITCODE -ne 0) {
        throw "pg_dump failed with exit code $LASTEXITCODE"
    }
    & $PgRestorePath --list $temporary | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "pg_restore could not read the new archive"
    }
    Move-Item -LiteralPath $temporary -Destination $OutputPath
} finally {
    $env:PGPASSWORD = $previousPassword
    Remove-Item -LiteralPath $temporary -Force -ErrorAction SilentlyContinue
}

$file = Get-Item -LiteralPath $OutputPath
[pscustomobject]@{
    Status = "DATABASE_DUMP_COMPLETE"
    Database = $DatabaseName
    Path = $file.FullName
    Bytes = $file.Length
} | ConvertTo-Json -Compress
