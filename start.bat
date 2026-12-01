@echo off
chcp 65001 >nul
setlocal
pushd "%~dp0" || exit /b 1

py -3 -c "import sys; sys.exit(sys.version_info < (3, 10))" >nul 2>&1
if not errorlevel 1 goto use_py
python -c "import sys; sys.exit(sys.version_info < (3, 10))" >nul 2>&1
if not errorlevel 1 goto use_python
echo Нужен Python 3.10 или новее.
set "kod=1"
goto finish

:use_py
py -3 -X utf8 client_gui.py %*
set "kod=%errorlevel%"
goto finish

:use_python
python -X utf8 client_gui.py %*
set "kod=%errorlevel%"

:finish
popd
if not "%kod%"=="0" pause
exit /b %kod%
