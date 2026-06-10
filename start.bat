@echo off
cd /d "%~dp0"

echo.
echo ============================================================
echo   Operacao Maracana - Subindo API + Dashboard
echo ============================================================
echo.

echo [1/2] Iniciando API (porta 8000) em background...
start "Maracana API" /min python -m uvicorn serving.api:app --host 0.0.0.0 --port 8000

echo Aguardando API inicializar...
timeout /t 3 /nobreak >nul

echo [2/2] Abrindo navegador...
start http://localhost:8000/docs
start http://localhost:8501

echo.
echo ============================================================
echo   API docs  : http://localhost:8000/docs
echo   Dashboard : http://localhost:8501
echo   (Feche esta janela para encerrar tudo)
echo ============================================================
echo.

python -m streamlit run serving/dashboard.py --server.port 8501

echo.
echo Dashboard encerrado. Encerrando API...
taskkill /f /fi "WINDOWTITLE eq Maracana API" >nul 2>&1
