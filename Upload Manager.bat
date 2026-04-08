@echo off
cd /d "%~dp0"

:: Kill by PID file
set "PIDFILE=%LOCALAPPDATA%\upload-manager\upload-manager.pid"
if exist "%PIDFILE%" (
    set /p OLD_PID=<"%PIDFILE%"
    taskkill /PID %OLD_PID% /F >nul 2>&1
    del "%PIDFILE%" >nul 2>&1
)

:: Kill by port as fallback
for /f "tokens=5" %%a in ('netstat -ano 2^>nul ^| findstr "127.0.0.1:8070" ^| findstr LISTENING') do (
    taskkill /PID %%a /F >nul 2>&1
)

ping -n 2 127.0.0.1 >nul
start "" pythonw upload-manager.py
