param(
    [Parameter(Mandatory = $true)]
    [string]$SubscriptionId,
    [string]$ResourcePrefix = "alphaprocreener-dev",
    [string]$Location = "eastus",
    [string]$AvailabilityZone = "1",
    [string]$VmSize = "Standard_F8as_v7",
    [string]$AdminUsername = "azuredev",
    [Parameter(Mandatory = $true)]
    [string]$SshPublicKeyPath,
    [string]$SshSourceCidr,
    [int]$DataDiskSizeGiB = 512,
    [int]$DataDiskIops = 6000,
    [int]$DataDiskThroughputMBps = 200,
    [string]$AzCliPath = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd"
)

$ErrorActionPreference = "Stop"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$template = Join-Path $scriptDir "main.bicep"
$resourceGroup = "rg-$ResourcePrefix"

foreach ($path in @($AzCliPath, $template, $SshPublicKeyPath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required deployment input does not exist: $path"
    }
}

if (-not $SshSourceCidr) {
    $publicIp = (
        Invoke-RestMethod -Uri "https://api.ipify.org" -UseBasicParsing
    ).ToString().Trim()
    if ($publicIp -notmatch '^\d{1,3}(\.\d{1,3}){3}$') {
        throw "Could not resolve the operator IPv4 address"
    }
    $SshSourceCidr = "$publicIp/32"
}

$sshPublicKey = (Get-Content -LiteralPath $SshPublicKeyPath -Raw).Trim()
if ($sshPublicKey -notmatch '^ssh-(ed25519|rsa) ') {
    throw "SSH public key is not an accepted OpenSSH key"
}

& $AzCliPath account set --subscription $SubscriptionId
if ($LASTEXITCODE -ne 0) {
    throw "Could not select Azure subscription"
}

& $AzCliPath group create `
    --name $resourceGroup `
    --location $Location `
    --tags `
        application=AlphaProcreener `
        environment=development `
        workload=advanced-realtime-v3 `
    --only-show-errors `
    --output none
if ($LASTEXITCODE -ne 0) {
    throw "Could not create resource group $resourceGroup"
}

$parameters = @(
    "resourcePrefix=$ResourcePrefix",
    "location=$Location",
    "availabilityZone=$AvailabilityZone",
    "vmSize=$VmSize",
    "adminUsername=$AdminUsername",
    "adminSshPublicKey=$sshPublicKey",
    "sshSourceCidr=$SshSourceCidr",
    "dataDiskSizeGiB=$DataDiskSizeGiB",
    "dataDiskIops=$DataDiskIops",
    "dataDiskThroughputMBps=$DataDiskThroughputMBps"
)

& $AzCliPath deployment group validate `
    --resource-group $resourceGroup `
    --name "$ResourcePrefix-validate" `
    --template-file $template `
    --parameters $parameters `
    --only-show-errors `
    --output none
if ($LASTEXITCODE -ne 0) {
    throw "Azure deployment validation failed"
}

$result = & $AzCliPath deployment group create `
    --resource-group $resourceGroup `
    --name "$ResourcePrefix-infrastructure" `
    --template-file $template `
    --parameters $parameters `
    --only-show-errors `
    --query properties.outputs `
    --output json
if ($LASTEXITCODE -ne 0) {
    throw "Azure infrastructure deployment failed"
}

$result
