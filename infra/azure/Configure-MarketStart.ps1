param(
    [Parameter(Mandatory = $true)]
    [string]$SubscriptionId,
    [string]$ResourceGroupName = "rg-alphaprocreener-dev",
    [string]$VmName = "vm-alphaprocreener-dev",
    [string]$AutomationAccountName = "aa-alphaprocreener-dev",
    [string]$RunbookName = "Start-MarketVm",
    [string]$ScheduleName = "XNYS-Market-Start",
    [string]$CheckRunbookName = "Check-MarketVm",
    [string]$CheckScheduleName = "XNYS-Market-Start-Check",
    [string]$ActionGroupName = "ag-alphaprocreener-dev-ops",
    [string]$AlertEmail,
    [string]$AzCliPath = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd"
)

$ErrorActionPreference = "Stop"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$runbookPath = Join-Path $scriptDir "Start-MarketVm.ps1"
$checkRunbookPath = Join-Path $scriptDir "Check-MarketVm.ps1"
foreach ($path in @($AzCliPath, $runbookPath, $checkRunbookPath)) {
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required market-start input does not exist: $path"
    }
}

& $AzCliPath account set --subscription $SubscriptionId
if ($LASTEXITCODE -ne 0) {
    throw "Could not select Azure subscription"
}

& $AzCliPath automation account create `
    --automation-account-name $AutomationAccountName `
    --resource-group $ResourceGroupName `
    --location eastus `
    --sku Basic `
    --tags `
        application=AlphaProcreener `
        environment=development `
        schedule=XNYS-market-hours `
    --only-show-errors `
    --output none
if ($LASTEXITCODE -ne 0) {
    throw "Could not create Azure Automation account"
}

$automationId = (
    & $AzCliPath automation account show `
        --automation-account-name $AutomationAccountName `
        --resource-group $ResourceGroupName `
        --query id `
        --output tsv
).Trim()
& $AzCliPath resource update `
    --ids $automationId `
    --set identity.type=SystemAssigned `
    --only-show-errors `
    --output none
if ($LASTEXITCODE -ne 0) {
    throw "Could not enable the Automation managed identity"
}
$principalId = (
    & $AzCliPath resource show `
        --ids $automationId `
        --query identity.principalId `
        --output tsv
).Trim()
if (-not $principalId) {
    throw "Automation managed identity was not assigned"
}

$vmId = (
    & $AzCliPath vm show `
        --resource-group $ResourceGroupName `
        --name $VmName `
        --query id `
        --output tsv
).Trim()
$roleAssignmentId = "639f4aa7-bbe9-56a0-9ad8-8b2b7f8e6a4f"
$roleAssignmentBody = @{
    properties = @{
        roleDefinitionId = (
            "/subscriptions/{0}/providers/Microsoft.Authorization/" +
            "roleDefinitions/9980e02c-c2be-4d73-94e8-173b1dc7cf3c"
        ) -f $SubscriptionId
        principalId = $principalId
        principalType = "ServicePrincipal"
    }
} | ConvertTo-Json -Depth 4
$roleAssignmentBodyPath = Join-Path $env:TEMP "$roleAssignmentId.json"
[System.IO.File]::WriteAllText(
    $roleAssignmentBodyPath,
    $roleAssignmentBody,
    (New-Object System.Text.UTF8Encoding($false))
)
try {
    $existingVmContributor = & $AzCliPath role assignment list `
        --assignee-object-id $principalId `
        --scope $vmId `
        --query "[?roleDefinitionName=='Virtual Machine Contributor'].id" `
        --only-show-errors `
        --output tsv
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect VM role assignments"
    }
    if (-not $existingVmContributor) {
        $roleAssignmentUri = (
            "https://management.azure.com{0}/providers/Microsoft.Authorization/" +
            "roleAssignments/{1}?api-version=2022-04-01"
        ) -f $vmId, $roleAssignmentId
        & $AzCliPath rest `
            --method put `
            --uri $roleAssignmentUri `
            --body "@$roleAssignmentBodyPath" `
            --only-show-errors `
            --output none
        if ($LASTEXITCODE -ne 0) {
            throw "Could not grant VM start permission to Automation"
        }
    }
} finally {
    Remove-Item `
        -LiteralPath $roleAssignmentBodyPath `
        -Force `
        -ErrorAction SilentlyContinue
}

foreach ($runbook in @(
    @{
        Name = $RunbookName
        Path = $runbookPath
        Description = "Start AlphaProcreener on XNYS sessions"
    },
    @{
        Name = $CheckRunbookName
        Path = $checkRunbookPath
        Description = "Fail unless AlphaProcreener is running by 08:35 ET"
    }
)) {
    $existingRunbook = & $AzCliPath automation runbook list `
        --automation-account-name $AutomationAccountName `
        --resource-group $ResourceGroupName `
        --query "[?name=='$($runbook.Name)']" `
        --only-show-errors `
        --output tsv
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect market-start runbooks"
    }
    if (-not $existingRunbook) {
        & $AzCliPath automation runbook create `
            --automation-account-name $AutomationAccountName `
            --resource-group $ResourceGroupName `
            --name $runbook.Name `
            --type PowerShell `
            --location eastus `
            --description $runbook.Description `
            --log-progress false `
            --log-verbose false `
            --only-show-errors `
            --output none
        if ($LASTEXITCODE -ne 0) {
            throw "Could not create Automation runbook $($runbook.Name)"
        }
    }

    & $AzCliPath automation runbook replace-content `
        --automation-account-name $AutomationAccountName `
        --resource-group $ResourceGroupName `
        --name $runbook.Name `
        --content "@$($runbook.Path)" `
        --only-show-errors `
        --output none
    if ($LASTEXITCODE -ne 0) {
        throw "Could not update Automation runbook $($runbook.Name)"
    }
    & $AzCliPath automation runbook publish `
        --automation-account-name $AutomationAccountName `
        --resource-group $ResourceGroupName `
        --name $runbook.Name `
        --only-show-errors `
        --output none
    if ($LASTEXITCODE -ne 0) {
        throw "Could not publish Automation runbook $($runbook.Name)"
    }
}

function Get-NextEasternStart {
    param([Parameter(Mandatory = $true)][TimeSpan]$TimeOfDay)

    $eastern = [TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
    $now = [TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::UtcNow, $eastern)
    $candidate = $now.Date.Add($TimeOfDay)
    if ($candidate -le $now.AddMinutes(5)) {
        $candidate = $candidate.AddDays(1)
    }
    $candidate = [DateTime]::SpecifyKind(
        $candidate,
        [DateTimeKind]::Unspecified
    )
    return [DateTimeOffset]::new(
        $candidate,
        $eastern.GetUtcOffset($candidate)
    ).ToString("yyyy-MM-dd HH:mm:ss zzz")
}

function Set-DailyAutomationSchedule {
    param(
        [Parameter(Mandatory = $true)][string]$Name,
        [Parameter(Mandatory = $true)][string]$Description,
        [Parameter(Mandatory = $true)][string]$StartTime,
        [Parameter(Mandatory = $true)][string]$LinkedRunbook
    )

    $jobSchedulesUri = (
        "https://management.azure.com/subscriptions/{0}/resourceGroups/{1}" +
        "/providers/Microsoft.Automation/automationAccounts/{2}" +
        "/jobSchedules?api-version=2024-10-23"
    ) -f (
        $SubscriptionId,
        $ResourceGroupName,
        $AutomationAccountName
    )
    $jobSchedules = (
        & $AzCliPath rest `
            --method get `
            --uri $jobSchedulesUri `
            --only-show-errors `
            --output json
    ) | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect Automation job schedules"
    }
    $existingLink = @($jobSchedules.value) |
        Where-Object {
            $_.properties.schedule.name -eq $Name -and
            $_.properties.runbook.name -eq $LinkedRunbook
        } |
        Select-Object -First 1

    $schedules = (
        & $AzCliPath automation schedule list `
        --automation-account-name $AutomationAccountName `
        --resource-group $ResourceGroupName `
        --only-show-errors `
        --output json
    ) | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect Automation schedule $Name"
    }
    $existingSchedule = @($schedules) |
        Where-Object { $_.name -eq $Name } |
        Select-Object -First 1
    $desiredClock = [DateTimeOffset]::Parse($StartTime).ToString("HH:mm")
    $scheduleMatches = (
        $existingSchedule -and
        [DateTimeOffset]::Parse(
            $existingSchedule.startTime
        ).ToString("HH:mm") -eq $desiredClock -and
        $existingSchedule.timeZone -eq "America/New_York" -and
        $existingSchedule.frequency -eq "Day" -and
        $existingSchedule.interval -eq 1 -and
        $existingSchedule.isEnabled
    )
    if ($existingSchedule -and -not $scheduleMatches) {
        foreach ($link in @($jobSchedules.value)) {
            if ($link.properties.schedule.name -ne $Name) {
                continue
            }
            $linkedJobScheduleId = $link.properties.jobScheduleId
            if (-not $linkedJobScheduleId) {
                throw "Could not identify the linked job schedule for $Name"
            }
            $jobScheduleUri = (
                "https://management.azure.com/subscriptions/{0}/resourceGroups/{1}" +
                "/providers/Microsoft.Automation/automationAccounts/{2}" +
                "/jobSchedules/{3}?api-version=2024-10-23"
            ) -f (
                $SubscriptionId,
                $ResourceGroupName,
                $AutomationAccountName,
                $linkedJobScheduleId
            )
            & $AzCliPath rest `
                --method delete `
                --uri $jobScheduleUri `
                --only-show-errors `
                --output none
            if ($LASTEXITCODE -ne 0) {
                throw "Could not unlink Automation schedule $Name"
            }
        }
        & $AzCliPath automation schedule delete `
            --automation-account-name $AutomationAccountName `
            --resource-group $ResourceGroupName `
            --name $Name `
            --yes `
            --only-show-errors `
            --output none
        if ($LASTEXITCODE -ne 0) {
            throw "Could not replace Automation schedule $Name"
        }
        $existingSchedule = $null
        $existingLink = $null
    }

    if (-not $existingSchedule) {
        & $AzCliPath automation schedule create `
            --automation-account-name $AutomationAccountName `
            --resource-group $ResourceGroupName `
            --name $Name `
            --description $Description `
            --frequency Day `
            --interval 1 `
            --start-time $StartTime `
            --expiry-time "2028-01-01 00:00:00 -05:00" `
            --time-zone "America/New_York" `
            --only-show-errors `
            --output none
        if ($LASTEXITCODE -ne 0) {
            throw "Could not create Automation schedule $Name"
        }
    }

    if ($existingLink) {
        return
    }

    $jobScheduleId = [Guid]::NewGuid().ToString()
    $jobScheduleBody = @{
        properties = @{
            runbook = @{
                name = $LinkedRunbook
            }
            schedule = @{
                name = $Name
            }
            parameters = @{
                ResourceGroupName = $ResourceGroupName
                VmName = $VmName
            }
        }
    } | ConvertTo-Json -Depth 6
    $bodyPath = Join-Path $env:TEMP "$JobScheduleId.json"
    [System.IO.File]::WriteAllText(
        $bodyPath,
        $jobScheduleBody,
        (New-Object System.Text.UTF8Encoding($false))
    )
    try {
        $uri = (
            "https://management.azure.com/subscriptions/{0}/resourceGroups/{1}" +
            "/providers/Microsoft.Automation/automationAccounts/{2}" +
            "/jobSchedules/{3}?api-version=2024-10-23"
        ) -f (
            $SubscriptionId,
            $ResourceGroupName,
            $AutomationAccountName,
            $JobScheduleId
        )
        & $AzCliPath rest `
            --method put `
            --uri $uri `
            --body "@$bodyPath" `
            --only-show-errors `
            --output none
        if ($LASTEXITCODE -ne 0) {
            throw "Could not link schedule $Name to runbook $LinkedRunbook"
        }
    } finally {
        Remove-Item -LiteralPath $bodyPath -Force -ErrorAction SilentlyContinue
    }
}

Set-DailyAutomationSchedule `
    -Name $ScheduleName `
    -Description "Daily 08:30 ET start; runbook skips weekends and XNYS holidays" `
    -StartTime (Get-NextEasternStart -TimeOfDay ([TimeSpan]::FromHours(8.5))) `
    -LinkedRunbook $RunbookName
Set-DailyAutomationSchedule `
    -Name $CheckScheduleName `
    -Description "Daily 08:35 ET running-state check; skips non-XNYS sessions" `
    -StartTime (Get-NextEasternStart -TimeOfDay ([TimeSpan]::FromMinutes(515))) `
    -LinkedRunbook $CheckRunbookName

if (-not $AlertEmail) {
    $AlertEmail = (
        & $AzCliPath account show --query user.name --output tsv
    ).Trim()
}
if ($AlertEmail -notmatch '^[^@\s]+@[^@\s]+\.[^@\s]+$') {
    throw "An email address is required for market-start failure notifications"
}
& $AzCliPath monitor action-group create `
    --resource-group $ResourceGroupName `
    --name $ActionGroupName `
    --short-name "AlphaOps" `
    --action email Owner $AlertEmail usecommonalertschema `
    --only-show-errors `
    --output none
if ($LASTEXITCODE -ne 0) {
    throw "Could not create market-start notification action group"
}
$actionGroupId = (
    & $AzCliPath monitor action-group show `
        --resource-group $ResourceGroupName `
        --name $ActionGroupName `
        --query id `
        --output tsv
).Trim()

$alertName = "alphaprocreener-market-start-failures"
$alertBody = @{
    location = "global"
    properties = @{
        description = "Email when the 08:30 start or 08:35 running check fails"
        severity = 1
        enabled = $true
        scopes = @($automationId)
        evaluationFrequency = "PT1M"
        windowSize = "PT5M"
        criteria = @{
            "odata.type" = "Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria"
            allOf = @(
                @{
                    name = "FailedMarketStartJob"
                    metricName = "TotalJob"
                    metricNamespace = "Microsoft.Automation/automationAccounts"
                    operator = "GreaterThan"
                    threshold = 0
                    timeAggregation = "Total"
                    dimensions = @(
                        @{
                            name = "Runbook"
                            operator = "Include"
                            values = @($RunbookName, $CheckRunbookName)
                        },
                        @{
                            name = "Status"
                            operator = "Include"
                            values = @("Failed")
                        }
                    )
                    skipMetricValidation = $false
                }
            )
        }
        autoMitigate = $true
        actions = @(
            @{
                actionGroupId = $actionGroupId
            }
        )
    }
} | ConvertTo-Json -Depth 12
$alertBodyPath = Join-Path $env:TEMP "$alertName.json"
[System.IO.File]::WriteAllText(
    $alertBodyPath,
    $alertBody,
    (New-Object System.Text.UTF8Encoding($false))
)
try {
    $alertUri = (
        "https://management.azure.com/subscriptions/{0}/resourceGroups/{1}" +
        "/providers/Microsoft.Insights/metricAlerts/{2}?api-version=2018-03-01"
    ) -f (
        $SubscriptionId,
        $ResourceGroupName,
        $alertName
    )
    & $AzCliPath rest `
        --method put `
        --uri $alertUri `
        --body "@$alertBodyPath" `
        --only-show-errors `
        --output none
    if ($LASTEXITCODE -ne 0) {
        throw "Could not create market-start failure alert"
    }
} finally {
    Remove-Item -LiteralPath $alertBodyPath -Force -ErrorAction SilentlyContinue
}

[pscustomobject]@{
    AutomationAccount = $AutomationAccountName
    Runbook = $RunbookName
    Schedule = $ScheduleName
    TimeZone = "America/New_York"
    StartTime = "08:30"
    CheckSchedule = $CheckScheduleName
    CheckTime = "08:35"
    FailureAlert = $alertName
    ActionGroup = $ActionGroupName
    WeekendAndHolidayGuard = $true
} | ConvertTo-Json -Compress
