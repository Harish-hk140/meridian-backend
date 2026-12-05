@echo off
set BASE=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set PYTHON=%BASE%\.venv\Scripts\python.exe
cd /d "%BASE%"
"%PYTHON%" list_models.py 1>"%BASE%\models.log" 2>&1
