param(
    [string]$ResourceGroupName = "rg-alphaprocreener-dev",
    [string]$VmName = "vm-alphaprocreener-dev",
    [ValidateRange(1, 5)]
    [int]$RetryCount = 3,
    [ValidateRange(5, 300)]
    [int]$RetryDelaySeconds = 30
)

$ErrorActionPreference = "Stop"
$null = Disable-AzContextAutosave -Scope Process
$context = (Connect-AzAccount -Identity).Context
$null = Set-AzContext -SubscriptionId $context.Subscription.Id `
    -DefaultProfile $context

$eastern = [TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
$now = [TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::UtcNow, $eastern)
$date = $now.Date
if ($now.DayOfWeek -in @(
    [DayOfWeek]::Saturday,
    [DayOfWeek]::Sunday
)) {
    Write-Output "SKIP_NON_SESSION_WEEKEND date=$($date.ToString('yyyy-MM-dd'))"
    return
}

$marketHolidays = @(
    "2026-11-26",
    "2026-12-25",
    "2027-01-01",
    "2027-01-18",
    "2027-02-15",
    "2027-03-26",
    "2027-05-31",
    "2027-06-18",
    "2027-07-05",
    "2027-09-06",
    "2027-11-25",
    "2027-12-24"
)
if ($date.ToString("yyyy-MM-dd") -in $marketHolidays) {
    Write-Output "SKIP_NON_SESSION_HOLIDAY date=$($date.ToString('yyyy-MM-dd'))"
    return
}

for ($attempt = 1; $attempt -le $RetryCount; $attempt++) {
    try {
        $status = Get-AzVM `
            -ResourceGroupName $ResourceGroupName `
            -Name $VmName `
            -Status `
            -DefaultProfile $context
        $powerState = (
            $status.Statuses |
                Where-Object { $_.Code -like "PowerState/*" } |
                Select-Object -First 1
        ).Code
        if ($powerState -eq "PowerState/running") {
            Write-Output (
                "MARKET_VM_ALREADY_RUNNING date={0} attempt={1}" -f
                $date.ToString("yyyy-MM-dd"),
                $attempt
            )
            return
        }

        $result = Start-AzVM `
            -ResourceGroupName $ResourceGroupName `
            -Name $VmName `
            -DefaultProfile $context
        if (-not $result.IsSuccessStatusCode) {
            throw "Azure VM start returned $($result.StatusCode)"
        }

        $status = Get-AzVM `
            -ResourceGroupName $ResourceGroupName `
            -Name $VmName `
            -Status `
            -DefaultProfile $context
        $powerState = (
            $status.Statuses |
                Where-Object { $_.Code -like "PowerState/*" } |
                Select-Object -First 1
        ).Code
        if ($powerState -eq "PowerState/running") {
            Write-Output (
                "MARKET_VM_STARTED date={0} attempt={1}" -f
                $date.ToString("yyyy-MM-dd"),
                $attempt
            )
            return
        }
        throw "Azure VM power state after start is $powerState"
    } catch {
        Write-Warning (
            "VM start attempt {0}/{1} failed: {2}" -f
            $attempt,
            $RetryCount,
            $_.Exception.Message
        )
        if ($attempt -lt $RetryCount) {
            Start-Sleep -Seconds $RetryDelaySeconds
        }
    }
}

throw "Azure VM failed to reach running state after $RetryCount attempts"
