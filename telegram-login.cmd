@echo off
setlocal
cd /d "%~dp0"
if not exist .local mkdir .local
if not exist .local\test-channel.txt powershell.exe -NoProfile -Command "Read-Host 'Telegram TEST link (Enter to skip)' | Set-Content -Encoding utf8 .local\test-channel.txt"
docker compose --profile social stop telegram
docker compose --profile social run --rm --build --no-deps telegram python telegram_feed.py --login || goto failed
call start.cmd
exit /b %errorlevel%
:failed
echo Telegram login failed.
pause
exit /b 1
