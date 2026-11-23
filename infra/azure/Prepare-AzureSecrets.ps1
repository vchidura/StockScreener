param(
    [string]$SourceEnvFile,
    [string]$OutputFile = (
        Join-Path $HOME ".config\alphaprocreener-dev\deployment.env"
    ),
    [switch]$Replace
)

$ErrorActionPreference = "Stop"
if (-not $SourceEnvFile) {
    $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    $repositoryRoot = Split-Path -Parent (Split-Path -Parent $scriptDir)
    $SourceEnvFile = Join-Path $repositoryRoot "backend\.env"
}

if (-not (Test-Path -LiteralPath $SourceEnvFile)) {
    throw "Source environment file does not exist: $SourceEnvFile"
}
if ((Test-Path -LiteralPath $OutputFile) -and -not $Replace) {
    throw "Secret output already exists; use -Replace to rotate it"
}

$settings = @{}
Get-Content -LiteralPath $SourceEnvFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
        $settings[$matches[1].Trim()] = (
            $matches[2].Trim().Trim('"').Trim("'")
        )
    }
}
$providerKey = [string]$settings["POLYGON_API_KEY"]
if (-not $providerKey.Trim()) {
    throw "POLYGON_API_KEY is missing from $SourceEnvFile"
}
$finnhubKey = [string]$settings["FINNHUB_API_KEY"]
if (-not $finnhubKey.Trim()) {
    throw "FINNHUB_API_KEY is missing from $SourceEnvFile"
}

function New-UrlSafeSecret {
    $bytes = New-Object byte[] 48
    $generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    } finally {
        $generator.Dispose()
    }
    return [Convert]::ToBase64String($bytes).TrimEnd("=").
        Replace("+", "-").Replace("/", "_")
}

$directory = Split-Path -Parent $OutputFile
New-Item -ItemType Directory -Path $directory -Force | Out-Null

$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$directorySecurity = New-Object System.Security.AccessControl.DirectorySecurity
$directorySecurity.SetAccessRuleProtection($true, $false)
$directoryRule = New-Object System.Security.AccessControl.FileSystemAccessRule(
    $identity,
    [System.Security.AccessControl.FileSystemRights]::FullControl,
    [System.Security.AccessControl.InheritanceFlags]"ContainerInherit, ObjectInherit",
    [System.Security.AccessControl.PropagationFlags]::None,
    [System.Security.AccessControl.AccessControlType]::Allow
)
$directorySecurity.AddAccessRule($directoryRule)
Set-Acl -LiteralPath $directory -AclObject $directorySecurity

$content = @(
    "POSTGRES_ADMIN_USER=postgres"
    "POSTGRES_ADMIN_PASSWORD=$(New-UrlSafeSecret)"
    "POLYGON_API_KEY=$providerKey"
    "FINNHUB_API_KEY=$finnhubKey"
) -join "`n"
[System.IO.File]::WriteAllText(
    $OutputFile,
    $content + "`n",
    (New-Object System.Text.UTF8Encoding($false))
)

$fileSecurity = New-Object System.Security.AccessControl.FileSecurity
$fileSecurity.SetAccessRuleProtection($true, $false)
$fileRule = New-Object System.Security.AccessControl.FileSystemAccessRule(
    $identity,
    [System.Security.AccessControl.FileSystemRights]::FullControl,
    [System.Security.AccessControl.AccessControlType]::Allow
)
$fileSecurity.AddAccessRule($fileRule)
Set-Acl -LiteralPath $OutputFile -AclObject $fileSecurity

[pscustomobject]@{
    SecretFile = $OutputFile
    ProviderKeyIncluded = $true
    FinnhubKeyIncluded = $true
} | ConvertTo-Json -Compress
