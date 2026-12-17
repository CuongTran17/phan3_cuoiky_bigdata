@echo off
setlocal
cd /d "%~dp0"
if exist .local\telegram.json set "COMPOSE_PROFILES=social"
docker compose config --quiet || goto failed
docker compose up -d --build || goto failed
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop'; for ($i=0; $i -lt 90; $i++) {try { $jobs=(Invoke-RestMethod http://127.0.0.1:8281/jobs/overview -TimeoutSec 3).jobs; if ((($jobs | Where-Object state -eq 'RUNNING').name -contains 'orbit-prices') -and (($jobs | Where-Object state -eq 'RUNNING').name -contains 'orbit-activity') -and ((Invoke-RestMethod http://127.0.0.1:8503/_stcore/health -TimeoutSec 3) -eq 'ok')) {exit 0} } catch {}; Start-Sleep -Seconds 2 }; exit 1"
if errorlevel 1 goto failed
start "" http://127.0.0.1:8503
start "" http://127.0.0.1:8280
start "" http://127.0.0.1:8281
exit /b 0
:failed
docker compose ps -a
docker compose logs --tail 30 sql producer store
pause
exit /b 1
