@echo off
set VENV=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\.venv\Scripts\python.exe
set REQ=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\requirements.txt
set LOG=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\install.log

"%VENV%" -m pip install -r "%REQ%" 1>"%LOG%" 2>&1
echo DONE > "C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\install_done.txt"
