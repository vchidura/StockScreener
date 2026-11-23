param(
    [Parameter(Mandatory = $true)]
    [string]$SubscriptionId,
    [Parameter(Mandatory = $true)]
    [string]$VmSize,
    [Parameter(Mandatory = $true)]
    [string]$ResourceSuffix,
    [string]$Location = "eastus",
    [string]$Zone = "1",
    [Parameter(Mandatory = $true)]
    [string]$OperatorCidr,  # the operator public IPv4 /32 allowed to SSH; pass it, never store it in the repository
    [string]$SshPublicKeyPath = "$HOME\.ssh\alphaprocreener-dev.pub",
    [string]$AzCliPath = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd",
    [string]$BenchmarkSource = "http://10.42.1.4:9000"
)

$ErrorActionPreference = "Stop"
foreach ($path in @($AzCliPath, $SshPublicKeyPath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required benchmark input does not exist: $path"
    }
}

$resourceGroup = "rg-alphaprocreener-bench-$ResourceSuffix"
$vmName = "vm-bench-$ResourceSuffix"
$vnetName = "vnet-bench-$ResourceSuffix"
$subnetName = "runtime"
$nsgName = "nsg-bench-$ResourceSuffix"
$publicIpName = "pip-bench-$ResourceSuffix"
$nicName = "nic-bench-$ResourceSuffix"
$currentResourceGroup = "rg-alphaprocreener-dev"
$currentVnetName = "vnet-alphaprocreener-dev"
$currentPeeringName = "peer-bench-$ResourceSuffix"
$benchmarkPeeringName = "peer-alphaprocreener-dev"
$addressPrefix = "10.43.0.0/16"
$subnetPrefix = "10.43.1.0/24"
$createdResourceGroup = $false
$createdCurrentPeering = $false

function Invoke-Az {
    param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Arguments)

    & $AzCliPath @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Azure CLI failed: az $($Arguments -join ' ')"
    }
}

& $AzCliPath account set --subscription $SubscriptionId
if ($LASTEXITCODE -ne 0) {
    throw "Could not select Azure subscription"
}
if (
    (& $AzCliPath group exists --name $resourceGroup --output tsv).Trim() -eq
    "true"
) {
    throw "Benchmark resource group already exists: $resourceGroup"
}

try {
    Invoke-Az group create `
        --name $resourceGroup `
        --location $Location `
        --tags application=AlphaProcreener purpose=cpu-benchmark `
        --output none
    $createdResourceGroup = $true

    Invoke-Az network vnet create `
        --resource-group $resourceGroup `
        --name $vnetName `
        --address-prefixes $addressPrefix `
        --subnet-name $subnetName `
        --subnet-prefixes $subnetPrefix `
        --output none
    Invoke-Az network nsg create `
        --resource-group $resourceGroup `
        --name $nsgName `
        --location $Location `
        --output none
    Invoke-Az network nsg rule create `
        --resource-group $resourceGroup `
        --nsg-name $nsgName `
        --name AllowSshFromOperator `
        --priority 100 `
        --access Allow `
        --direction Inbound `
        --protocol Tcp `
        --source-address-prefixes $OperatorCidr `
        --source-port-ranges '*' `
        --destination-address-prefixes '*' `
        --destination-port-ranges 22 `
        --output none
    Invoke-Az network public-ip create `
        --resource-group $resourceGroup `
        --name $publicIpName `
        --location $Location `
        --sku Standard `
        --allocation-method Static `
        --zone $Zone `
        --output none
    Invoke-Az network nic create `
        --resource-group $resourceGroup `
        --name $nicName `
        --location $Location `
        --vnet-name $vnetName `
        --subnet $subnetName `
        --network-security-group $nsgName `
        --public-ip-address $publicIpName `
        --output none

    $currentVnetId = (
        & $AzCliPath network vnet show `
            --resource-group $currentResourceGroup `
            --name $currentVnetName `
            --query id `
            --output tsv
    ).Trim()
    if ($LASTEXITCODE -ne 0 -or -not $currentVnetId) {
        throw "Could not resolve the current VNet"
    }
    $benchmarkVnetId = (
        & $AzCliPath network vnet show `
            --resource-group $resourceGroup `
            --name $vnetName `
            --query id `
            --output tsv
    ).Trim()
    if ($LASTEXITCODE -ne 0 -or -not $benchmarkVnetId) {
        throw "Could not resolve the benchmark VNet"
    }

    Invoke-Az network vnet peering create `
        --resource-group $currentResourceGroup `
        --vnet-name $currentVnetName `
        --name $currentPeeringName `
        --remote-vnet $benchmarkVnetId `
        --allow-vnet-access `
        --output none
    $createdCurrentPeering = $true
    Invoke-Az network vnet peering create `
        --resource-group $resourceGroup `
        --vnet-name $vnetName `
        --name $benchmarkPeeringName `
        --remote-vnet $currentVnetId `
        --allow-vnet-access `
        --output none

    Invoke-Az vm create `
        --resource-group $resourceGroup `
        --name $vmName `
        --location $Location `
        --zone $Zone `
        --nics $nicName `
        --image Ubuntu2404 `
        --size $VmSize `
        --admin-username azuredev `
        --ssh-key-values $SshPublicKeyPath `
        --security-type TrustedLaunch `
        --enable-secure-boot true `
        --enable-vtpm true `
        --os-disk-size-gb 64 `
        --storage-sku StandardSSD_LRS `
        --output none

    $scripts = @(
        "set -eu",
        "export DEBIAN_FRONTEND=noninteractive",
        "apt-get update >/dev/null",
        "apt-get install -y docker.io curl >/dev/null",
        "systemctl enable --now docker",
        "curl --fail --silent --show-error '$BenchmarkSource/bench-backend-e789.tar' --output /tmp/backend.tar",
        "docker image load --input /tmp/backend.tar",
        "curl --fail --silent --show-error '$BenchmarkSource/deployment/infra/azure/cpu-benchmark.py' --output /tmp/cpu-benchmark.py",
        "curl --fail --silent --show-error '$BenchmarkSource/deployment/infra/azure/run-cpu-benchmarks.sh' --output /tmp/run-cpu-benchmarks.sh",
        "chmod 0755 /tmp/run-cpu-benchmarks.sh",
        "bash /tmp/run-cpu-benchmarks.sh sha256:e78957c5616d21fdc06228ce5db35417ed98e5fce5a31515d1403a2797264233 /tmp/cpu-benchmark.py"
    )
    $result = & $AzCliPath vm run-command invoke `
        --resource-group $resourceGroup `
        --name $vmName `
        --command-id RunShellScript `
        --scripts $scripts `
        --query "value[0].message" `
        --output tsv
    if ($LASTEXITCODE -ne 0) {
        throw "Benchmark run command failed"
    }
    $resultText = $result -join "`n"
    if (
        $resultText -notmatch "SINGLE iteration=1" -or
        $resultText -notmatch "PARALLEL iteration=8"
    ) {
        throw "Benchmark output is incomplete: $resultText"
    }
    Write-Output "CANDIDATE_SIZE=$VmSize"
    Write-Output $resultText
} finally {
    if ($createdCurrentPeering) {
        & $AzCliPath network vnet peering delete `
            --resource-group $currentResourceGroup `
            --vnet-name $currentVnetName `
            --name $currentPeeringName `
            --output none
    }
    if ($createdResourceGroup) {
        & $AzCliPath group delete `
            --name $resourceGroup `
            --yes `
            --no-wait `
            --output none
        for ($attempt = 1; $attempt -le 120; $attempt++) {
            $exists = (
                & $AzCliPath group exists `
                    --name $resourceGroup `
                    --output tsv
            ).Trim()
            if ($exists -eq "false") {
                Write-Output "BENCHMARK_RESOURCE_GROUP_DELETED=$resourceGroup"
                break
            }
            if ($attempt -eq 120) {
                throw "Benchmark resource group deletion did not complete"
            }
            Start-Sleep -Seconds 5
        }
    }
}
