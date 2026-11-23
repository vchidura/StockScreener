$ErrorActionPreference = "Stop"
$patterns = "(?i)(advanced-realtime-v3|run_advanced_realtime_v3|docker\s+compose.+advanced-realtime-v3)"
$findings = New-Object System.Collections.Generic.List[object]

Get-ScheduledTask | ForEach-Object {
    $task = $_
    foreach ($action in @($task.Actions)) {
        $text = (
            "$($task.TaskPath)$($task.TaskName) " +
            "$($action.Execute) $($action.Arguments)"
        )
        if ($text -match $patterns) {
            $findings.Add([pscustomobject]@{
                Kind = "ScheduledTask"
                Name = "$($task.TaskPath)$($task.TaskName)"
                State = [string]$task.State
                Command = "$($action.Execute) $($action.Arguments)"
            })
        }
    }
}

Get-CimInstance Win32_StartupCommand | ForEach-Object {
    if ("$($_.Name) $($_.Command)" -match $patterns) {
        $findings.Add([pscustomobject]@{
            Kind = "StartupCommand"
            Name = $_.Name
            State = "ENABLED"
            Command = $_.Command
        })
    }
}

Get-CimInstance Win32_Process |
    Where-Object {
        $_.Name -in @("docker.exe", "node.exe", "python.exe", "pythonw.exe") -and
        $_.CommandLine -match $patterns
    } |
    ForEach-Object {
        $findings.Add([pscustomobject]@{
            Kind = "RunningWatcher"
            Name = $_.Name
            State = "RUNNING"
            Command = $_.CommandLine
        })
    }

$blocking = @(
    $findings | Where-Object {
        $_.Kind -ne "ScheduledTask" -or $_.State -ne "Disabled"
    }
)
$disabledTasks = @(
    $findings | Where-Object {
        $_.Kind -eq "ScheduledTask" -and $_.State -eq "Disabled"
    } | ForEach-Object { $_.Name }
)
[pscustomobject]@{
    Status = if ($blocking.Count -eq 0) { "PASS" } else { "FAIL" }
    BlockingFindings = $blocking
    DisabledProviderTasks = $disabledTasks
} | ConvertTo-Json -Depth 5
exit $(if ($blocking.Count -eq 0) { 0 } else { 2 })
