@echo off
setlocal EnableExtensions

cd /d "%~dp0"

if /I "%~1"=="stop" goto :stop_all

if not exist ".env" (
    echo [ERROR] .env file not found. Copy .env.example to .env and configure it first.
    pause
    exit /b 1
)

docker info >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Docker Desktop is not running. Start Docker Desktop and try again.
    pause
    exit /b 1
)

REM Warn if free RAM is tight before launching all profiles together
for /f %%R in ('powershell -NoProfile -Command "[int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)"') do set "FREE_MB=%%R"
echo [INFO] Free system RAM: %FREE_MB% MB
if %FREE_MB% LSS 5120 (
    echo [WARN] Less than 5 GB RAM free. Running streaming + warehouse together may lag on 16 GB laptops.
    choice /C YN /M "Continue starting all services"
    if errorlevel 2 exit /b 0
)

REM Detect Python activation command (prefer conda env if available)
if "%CONDA_ENV%"=="" set "CONDA_ENV=ai-pipeline"
set "ACTIVATE_CMD=echo Using active Python"
where conda.bat >nul 2>&1
if not errorlevel 1 (
    set "ACTIVATE_CMD=call conda.bat activate %CONDA_ENV%"
)

echo.
echo [1/4] Starting PostgreSQL...
docker compose up -d postgres
if errorlevel 1 goto :fail

echo [2/4] Starting streaming profile (Kafka + Spark)...
docker compose --profile streaming up -d
if errorlevel 1 goto :fail

echo [3/4] Starting warehouse profile (Airflow + Metabase)...
docker compose --profile warehouse up -d
if errorlevel 1 goto :fail

echo [4/4] Opening application terminals...
start "Spark 3-in-1 Streaming" cmd /s /k "cd /d "%~dp0" && docker exec -it crypto_dw_spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /app/src/pipeline/streaming/spark_streaming_job.py"
start "Binance Ingestion" cmd /s /k "cd /d "%~dp0" && %ACTIVATE_CMD% && python -m pipeline.ingest --source binance --symbol BTCUSDT --sink kafka"
start "Anomaly Worker" cmd /s /k "cd /d "%~dp0" && %ACTIVATE_CMD% && python -m pipeline.processing.process"
start "FastAPI Server" cmd /s /k "cd /d "%~dp0" && %ACTIVATE_CMD% && uvicorn pipeline.api.main:app --port 8000"

echo.
echo ============================================================
echo All services launched. Wait ~30-60s for web UIs to be ready:
echo   - Airflow  : http://localhost:8080  (user: admin)
echo   - Metabase : http://localhost:3000  (role: bi_reader)
echo   - FastAPI  : http://127.0.0.1:8000/docs
echo.
echo If Airflow password file is missing after container recreate:
echo   docker exec -it crypto_dw_airflow airflow users reset-password -u admin -p ^<new_password^>
echo.
echo To stop all containers safely (keeps DB data):
echo   run.bat stop
echo ============================================================
echo.
pause
exit /b 0

:stop_all
echo Stopping all Compose profiles (volumes/data are preserved)...
docker compose --profile streaming --profile warehouse stop
exit /b %errorlevel%

:fail
echo [ERROR] Failed to start Docker Compose services.
pause
exit /b 1
