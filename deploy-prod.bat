@echo off
REM Music Stats - build a fresh jar, then restart the app with it.
REM The running app keeps serving during the build and is only stopped once the build succeeds.
setlocal
cd /d "%~dp0"
title Music Stats - deploy

echo Building...
call "%~dp0mvnw.cmd" clean package
if errorlevel 1 (
  echo.
  echo Build failed. The running app was left alone.
  pause
  exit /b 1
)

call "%~dp0music-stats.bat" deploy
