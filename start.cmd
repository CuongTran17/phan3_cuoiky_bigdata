@echo off
setlocal
cd /d "%~dp0"
docker compose config --quiet || goto failed
docker compose up -d --build || goto failed
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop'; for ($i=0; $i -lt 90; $i++) {try { $jobs=(Invoke-RestMethod http://127.0.0.1:8181/jobs/overview -TimeoutSec 3).jobs; if (($jobs.state -contains 'RUNNING') -and ((Invoke-RestMethod http://127.0.0.1:8502/_stcore/health -TimeoutSec 3) -eq 'ok')) {exit 0} } catch {}; Start-Sleep -Seconds 2 }; exit 1"
if errorlevel 1 goto failed
start "" http://127.0.0.1:8502
start "" http://127.0.0.1:8180
start "" http://127.0.0.1:8181
exit /b 0
:failed
docker compose ps -a
docker compose logs --tail 30 sql producer store
pause
exit /b 1
