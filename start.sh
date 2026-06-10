#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

echo ""
echo "============================================================"
echo "  Operacao Maracana - Subindo API + Dashboard"
echo "============================================================"
echo ""

# Mata processos anteriores nas portas 8000 e 8501 (se houver)
echo "[0/2] Limpando portas 8000 e 8501..."
fuser -k 8000/tcp 2>/dev/null || true
fuser -k 8501/tcp 2>/dev/null || true

echo "[1/2] Iniciando API (porta 8000) em background..."
python -m uvicorn serving.api:app --host 0.0.0.0 --port 8000 &
API_PID=$!

echo "      Aguardando API inicializar..."
sleep 3

# Abre o navegador (detecta o sistema)
echo "[2/2] Abrindo navegador..."
if command -v xdg-open &>/dev/null; then
    xdg-open http://localhost:8000/docs &
    xdg-open http://localhost:8501 &
elif command -v open &>/dev/null; then       # macOS
    open http://localhost:8000/docs &
    open http://localhost:8501 &
fi

echo ""
echo "============================================================"
echo "  API docs  : http://localhost:8000/docs"
echo "  Dashboard : http://localhost:8501"
echo "  (Ctrl+C para encerrar tudo)"
echo "============================================================"
echo ""

# Encerra API quando o script terminar (Ctrl+C ou erro)
trap "echo ''; echo 'Encerrando...'; kill $API_PID 2>/dev/null; exit 0" INT TERM EXIT

python -m streamlit run serving/dashboard.py --server.port 8501
