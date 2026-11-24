@echo off
set "PYTHON_EXE=C:\Users\AmrutaMagar\AppData\Local\Programs\Python\Python314\python.exe"
if not exist "%PYTHON_EXE%" (
    echo Python was not found at "%PYTHON_EXE%".
    echo Install Python 3.14 or update PYTHON_EXE in this launcher.
    exit /b 1
)
"%PYTHON_EXE%" "%~dp0incremental_load_cli.py" %*
exit /b %ERRORLEVEL%
