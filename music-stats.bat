@echo off
REM Music Stats - (re)start the app (http://localhost:8080, live DB).
REM   music-stats.bat          restart the app
REM   music-stats.bat deploy   stop, copy the fresh target\ jar over the root jar, start (used by deploy-prod.bat)
REM The app always runs inside the "Music Stats" task (set up once by install-autostart.ps1): hidden, without
REM admin rights, started at boot, logging to music-stats.log. Closing this window does not stop it.
setlocal
cd /d "%~dp0"
title Music Stats

set "TASK=Music Stats"
set "JAR=%~dp0music-stats-0.0.1-SNAPSHOT.jar"
set "BUILT_JAR=%~dp0target\music-stats-0.0.1-SNAPSHOT.jar"
set "LOG=%~dp0music-stats.log"

schtasks /Query /TN "%TASK%" >nul 2>&1
if errorlevel 1 (
  echo The "%TASK%" task is missing. Run install-autostart.ps1 once as administrator.
  goto :fail
)

echo Stopping Music Stats...
schtasks /End /TN "%TASK%" >nul 2>&1
powershell -NoProfile -ExecutionPolicy Bypass -Command "function Test-Busy { @(Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue).Count -gt 0 }; function Wait-Free($s) { $d = (Get-Date).AddSeconds($s); while ((Test-Busy) -and (Get-Date) -lt $d) { Start-Sleep -Milliseconds 500 }; -not (Test-Busy) }; if (Wait-Free 20) { exit 0 }; Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue | ForEach-Object { Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue } | Where-Object { $_.ProcessName -in 'java','javaw' } | Stop-Process -Force -ErrorAction SilentlyContinue; if (Wait-Free 10) { exit 0 }; Write-Host 'Port 8080 is still in use and could not be freed. Run install-autostart.ps1 as administrator, or reboot.'; exit 1"
if errorlevel 1 goto :fail

if /i not "%~1"=="deploy" goto :start
if not exist "%BUILT_JAR%" (
  echo Built jar not found: "%BUILT_JAR%"
  goto :fail
)
REM The old process can hold the jar for a moment after the port closes, so retry the copy.
set /a TRIES=0
:copy
copy /Y "%BUILT_JAR%" "%JAR%" >nul 2>&1
if not errorlevel 1 goto :copied
set /a TRIES+=1
if %TRIES% geq 15 (
  echo Could not replace "%JAR%" ^(still in use^).
  goto :fail
)
timeout /t 1 /nobreak >nul
goto :copy
:copied
echo Deployed the new build.

:start
echo Starting Music Stats...
schtasks /Run /TN "%TASK%" >nul
if errorlevel 1 goto :fail
powershell -NoProfile -ExecutionPolicy Bypass -Command "Start-Sleep 3; $d = (Get-Date).AddMinutes(3); while ((Get-Date) -lt $d) { if (Get-NetTCPConnection -LocalPort 8080 -State Listen -ErrorAction SilentlyContinue) { Write-Host 'Music Stats is running: http://localhost:8080'; exit 0 }; if ((Get-ScheduledTask -TaskName '%TASK%').State -ne 'Running') { break }; Start-Sleep 2 }; Write-Host 'Music Stats did not come up. Last lines of music-stats.log:'; Get-Content -LiteralPath '%LOG%' -Tail 30 -ErrorAction SilentlyContinue; exit 1"
if errorlevel 1 goto :fail
timeout /t 5 >nul
exit /b 0

:fail
echo.
echo Music Stats did not start.
pause
exit /b 1
