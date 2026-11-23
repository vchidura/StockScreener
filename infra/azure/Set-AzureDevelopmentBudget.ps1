param(
    [Parameter(Mandatory = $true)]
    [string]$SubscriptionId,
    [string]$ResourceGroupName = "rg-alphaprocreener-dev",
    [decimal]$Amount = 247,
    [string]$BudgetName = "alphaprocreener-dev-monthly",
    [string]$AzCliPath = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd"
)

$ErrorActionPreference = "Stop"
if (-not (Test-Path -LiteralPath $AzCliPath)) {
    throw "Azure CLI is unavailable: $AzCliPath"
}

& $AzCliPath account set --subscription $SubscriptionId
if ($LASTEXITCODE -ne 0) {
    throw "Could not select Azure subscription"
}
$contactEmail = (
    & $AzCliPath account show --query user.name --output tsv
).Trim()
if (-not $contactEmail) {
    throw "Azure account contact email is unavailable"
}

$start = Get-Date -Day 1 -Hour 0 -Minute 0 -Second 0
$end = $start.AddYears(2)
$body = @{
    properties = @{
        category = "Cost"
        amount = $Amount
        timeGrain = "Monthly"
        timePeriod = @{
            startDate = $start.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
            endDate = $end.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        }
        notifications = @{
            Actual80 = @{
                enabled = $true
                operator = "GreaterThan"
                threshold = 80
                thresholdType = "Actual"
                contactEmails = @($contactEmail)
                contactRoles = @("Owner")
                contactGroups = @()
                locale = "en-us"
            }
            Forecast93 = @{
                enabled = $true
                operator = "GreaterThan"
                threshold = 93
                thresholdType = "Forecasted"
                contactEmails = @($contactEmail)
                contactRoles = @("Owner")
                contactGroups = @()
                locale = "en-us"
            }
            Actual100 = @{
                enabled = $true
                operator = "GreaterThan"
                threshold = 100
                thresholdType = "Actual"
                contactEmails = @($contactEmail)
                contactRoles = @("Owner")
                contactGroups = @()
                locale = "en-us"
            }
        }
    }
} | ConvertTo-Json -Depth 8

$bodyPath = Join-Path $env:TEMP "$BudgetName.json"
[System.IO.File]::WriteAllText(
    $bodyPath,
    $body,
    (New-Object System.Text.UTF8Encoding($false))
)
try {
    $uri = (
        "https://management.azure.com/subscriptions/{0}/resourceGroups/{1}" +
        "/providers/Microsoft.Consumption/budgets/{2}?api-version=2023-05-01"
    ) -f $SubscriptionId, $ResourceGroupName, $BudgetName
    & $AzCliPath rest `
        --method put `
        --uri $uri `
        --body "@$bodyPath" `
        --only-show-errors `
        --output none
    if ($LASTEXITCODE -ne 0) {
        throw "Azure budget creation failed"
    }
} finally {
    Remove-Item -LiteralPath $bodyPath -Force -ErrorAction SilentlyContinue
}

[pscustomobject]@{
    BudgetName = $BudgetName
    ResourceGroup = $ResourceGroupName
    Amount = $Amount
    ActualAlert = 80
    ForecastAlert = 93
    LimitAlert = 100
} | ConvertTo-Json -Compress
