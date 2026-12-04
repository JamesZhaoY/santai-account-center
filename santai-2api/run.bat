@echo off
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  echo [ERROR] .venv not found. Run: python -m venv .venv
  pause
  exit /b 1
)
".venv\Scripts\python.exe" main.py --serve --host 127.0.0.1 --port 8787
pause
