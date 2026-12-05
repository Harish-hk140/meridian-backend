@echo off
set BASE=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set PYTHON=%BASE%\.venv\Scripts\python.exe
set LOG=%BASE%\groq_test.log

cd /d "%BASE%"
"%PYTHON%" test_groq.py 1>"%LOG%" 2>&1
