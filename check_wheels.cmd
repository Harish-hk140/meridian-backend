@echo off
set LOG=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend\check_wheels.log

python -m pip install pydantic --dry-run 1>"%LOG%" 2>&1
python -m pip install pydantic==2.10.3 --dry-run 1>>"%LOG%" 2>&1
python -m pip install "pydantic>=2.0" --dry-run 1>>"%LOG%" 2>&1
echo DONE >> "%LOG%"
