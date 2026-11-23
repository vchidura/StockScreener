param(
    [string]$ResourceGroupName = "rg-alphaprocreener-dev",
    [string]$VmName = "vm-alphaprocreener-dev"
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
if ($powerState -ne "PowerState/running") {
    throw "VM_NOT_RUNNING_BY_0800_ET state=$powerState date=$($date.ToString('yyyy-MM-dd'))"
}

Write-Output "VM_RUNNING_BY_0800_ET date=$($date.ToString('yyyy-MM-dd'))"
