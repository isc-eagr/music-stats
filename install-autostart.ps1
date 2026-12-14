#Requires -RunAsAdministrator
# One-time setup: run Music Stats inside a "Music Stats" task that starts at every boot, before anyone logs in.
# Run it once from an administrator PowerShell; rerun it if the repo folder moves or JAVA_HOME changes (JDK upgrade).
#
# The task runs java directly, without admin rights ("Do not store password"), logging to music-stats.log.
# Your normal account gets full rights on the task, so music-stats.bat (desktop shortcut) and deploy-prod.bat
# can stop and start it from a normal window.
$ErrorActionPreference = 'Stop'

$taskName = 'Music Stats'
$jar = Join-Path $PSScriptRoot 'music-stats-0.0.1-SNAPSHOT.jar'
$log = Join-Path $PSScriptRoot 'music-stats.log'
$java = if ($env:JAVA_HOME -and (Test-Path "$env:JAVA_HOME\bin\java.exe")) { "$env:JAVA_HOME\bin\java.exe" } else { (Get-Command java).Source }

# Remove the old task(s) and any app they left running.
foreach ($old in 'Start Music stats', $taskName) {
    if (Get-ScheduledTask -TaskName $old -ErrorAction SilentlyContinue) {
        Stop-ScheduledTask -TaskName $old
        Unregister-ScheduledTask -TaskName $old -Confirm:$false
        Write-Host "Removed task '$old'."
    }
}
Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Get-Process -Id $_ -ErrorAction SilentlyContinue } |
    Where-Object { $_.ProcessName -in 'java', 'javaw' } |
    ForEach-Object { Write-Host "Stopping PID $($_.Id)."; Stop-Process -Id $_.Id -Force; Wait-Process -Id $_.Id -Timeout 30 -ErrorAction SilentlyContinue }
Remove-Item (Join-Path $PSScriptRoot 'music-stats-autostart.log') -ErrorAction SilentlyContinue

$action = New-ScheduledTaskAction -Execute $java -WorkingDirectory $PSScriptRoot `
    -Argument "-jar `"$jar`" --logging.file.name=`"$log`""
$trigger = New-ScheduledTaskTrigger -AtStartup
$trigger.Delay = 'PT1M'
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType S4U -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings `
    -Description 'Runs Music Stats at boot, without admin rights. Restart it with music-stats.bat.' | Out-Null

# By default only admins may end/run it; give your own account full rights on the task.
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$scheduler = New-Object -ComObject Schedule.Service
$scheduler.Connect()
$task = $scheduler.GetFolder('\').GetTask($taskName)
$sddl = $task.GetSecurityDescriptor(4)
if ($sddl -match "\(A;;[^;]*;;;$sid\)") { $sddl = $sddl -replace "\(A;;[^;]*;;;$sid\)", "(A;;FA;;;$sid)" }
else { $sddl = $sddl -replace '^D:([A-Z]*)', "D:`$1(A;;FA;;;$sid)" }
$task.SetSecurityDescriptor($sddl, 0)

Start-ScheduledTask -TaskName $taskName
Write-Host "Task '$taskName' installed and started. The app will be on http://localhost:8080 in about a minute."
