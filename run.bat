@echo off
setlocal EnableExtensions

cd /d "%~dp0"

if /I "%~1"=="stop" (
    echo Stopping all Compose profiles ^(volumes/data are preserved^)...
    docker compose --profile streaming --profile warehouse stop
    exit /b %errorlevel%
)

if "%CONDA_ENV%"=="" set "CONDA_ENV=ai-pipeline"
where conda.bat >nul 2>&1
if not errorlevel 1 (
    call conda.bat activate "%CONDA_ENV%"
)

where pythonw.exe >nul 2>&1
if not errorlevel 1 (
    start "" pythonw.exe "%~dp0scripts\control_panel.py"
) else (
    start "" python.exe "%~dp0scripts\control_panel.py"
)

exit /b 0
