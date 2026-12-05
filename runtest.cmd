@echo off
set BASE=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set PYTHON=%BASE%\.venv\Scripts\python.exe
set LOG=%BASE%\test.log

cd /d "%BASE%"
"%PYTHON%" -m pytest tests\ -v --tb=short 1>"%LOG%" 2>&1
echo %ERRORLEVEL% > "%BASE%\test_exit.txt"
