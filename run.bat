@echo off
set BACKEND=C:\Users\V.Harish kumar\Downloads\category-product-catalog-main\category-product-catalog-main\backend
set PYTHON=%BACKEND%\.venv\Scripts\python.exe

if "%1"=="install" (
    %PYTHON% -m pip install -r "%BACKEND%\requirements.txt" > "%BACKEND%\install.log" 2>&1
    echo Install done. See install.log
)

if "%1"=="test" (
    cd /d "%BACKEND%"
    %PYTHON% -m pytest tests\ -v > "%BACKEND%\test.log" 2>&1
    echo Tests done. See test.log
)

if "%1"=="list" (
    %PYTHON% -m pip list > "%BACKEND%\piplist.log" 2>&1
    echo Done. See piplist.log
)
