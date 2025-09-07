@echo off
setlocal ENABLEDELAYEDEXPANSION

REM Usage: run_scraper.bat websites.csv
set INPUT=%1
if "%INPUT%"=="" (
  echo Usage: run_scraper.bat websites.csv
  exit /b 1
)

if not exist .venv (
  echo Creating virtual environment...
  python -m venv .venv
)

echo Activating virtual environment...
call .\.venv\Scripts\activate.bat

echo Installing requirements...
pip install --upgrade pip
pip install -r requirements.txt

echo Running scraper...
python email_scraper.py --input %INPUT%

endlocal
