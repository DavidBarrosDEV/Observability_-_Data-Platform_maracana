param(
    [int]$NSessions = 500
)

$ErrorActionPreference = "Stop"
$ROOT = $PSScriptRoot

function Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function Ok($msg)   { Write-Host "    $msg" -ForegroundColor Green }
function Fail($msg) { Write-Host "ERRO: $msg" -ForegroundColor Red; exit 1 }

Set-Location $ROOT

Step "Gerando datasets ($NSessions sessoes)..."
python generate_all.py --n-sessions $NSessions
if ($LASTEXITCODE -ne 0) { Fail "generate_all.py falhou" }
Ok "Datasets gerados em data/raw/"

Step "Processando Bronze (JSONL -> Parquet particionado)..."
python -m pipeline.bronze_writer --mode file
if ($LASTEXITCODE -ne 0) { Fail "bronze_writer falhou" }
Ok "Bronze em data/bronze/"

Step "Processando Silver (QoE + CCV + SCTE-35 join)..."
python -m pipeline.silver_processor
if ($LASTEXITCODE -ne 0) { Fail "silver_processor falhou" }
Ok "Silver em data/silver/"

Step "Processando Gold (DuckDB batch + dedup global)..."
python -m pipeline.gold_batch
if ($LASTEXITCODE -ne 0) { Fail "gold_batch falhou" }
Ok "Gold em data/gold/"

Step "Executando data quality checks..."
python -m pipeline.quality_checks
Ok "Relatorio salvo em data/gold/_quality_reports/"

Write-Host "`n============================================================" -ForegroundColor Yellow
Write-Host "  Pipeline completo! Subindo dashboard..." -ForegroundColor Yellow
Write-Host "============================================================" -ForegroundColor Yellow
Write-Host "  Dashboard : http://localhost:8501" -ForegroundColor Green
Write-Host "  API docs  : http://localhost:8000/docs" -ForegroundColor Green
Write-Host "  (Ctrl+C para parar)" -ForegroundColor Gray
Write-Host "============================================================`n" -ForegroundColor Yellow

# Sobe a API em background
$api = Start-Process python -ArgumentList "-m uvicorn serving.api:app --host 0.0.0.0 --port 8000" `
    -PassThru -WindowStyle Hidden
Write-Host "API iniciada (PID $($api.Id))" -ForegroundColor Gray

# Sobe o dashboard em foreground
python -m streamlit run serving/dashboard.py --server.port 8501

# Mata a API ao sair
Stop-Process -Id $api.Id -Force -ErrorAction SilentlyContinue
