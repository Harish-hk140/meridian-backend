@echo off
set VENV=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\.venv\Scripts\python.exe
set BASE=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set LOG=%BASE%\test.log

cd /d "%BASE%"
"%VENV%" -m pytest tests\ -v --tb=short 1>"%LOG%" 2>&1
echo %ERRORLEVEL% > "%BASE%\test_exit.txt"
