@echo off
set BASE=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set LOG=%BASE%\setup.log

echo [1] Removing old venv... > "%LOG%" 2>&1
rmdir /s /q "%BASE%\.venv" >> "%LOG%" 2>&1

echo [2] Creating venv with system-site-packages... >> "%LOG%" 2>&1
python -m venv --system-site-packages "%BASE%\.venv" >> "%LOG%" 2>&1

echo [3] Installing requirements... >> "%LOG%" 2>&1
"%BASE%\.venv\Scripts\python.exe" -m pip install -r "%BASE%\requirements.txt" >> "%LOG%" 2>&1

echo [4] Listing installed packages... >> "%LOG%" 2>&1
"%BASE%\.venv\Scripts\python.exe" -m pip list >> "%LOG%" 2>&1

echo SETUP_DONE >> "%LOG%" 2>&1
echo SETUP_DONE > "%BASE%\setup_done.txt"
