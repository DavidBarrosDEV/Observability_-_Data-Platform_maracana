.PHONY: help generate pipeline gold serve dashboard test demo reset

PYTHON ?= python
N_SESSIONS ?= 500

help:
	@echo "Operação Maracanã — comandos disponíveis:"
	@echo "  make generate    Gera datasets sintéticos (JSONL) em data/raw/"
	@echo "  make pipeline    Executa Bronze → Silver → Gold em modo simulação"
	@echo "  make gold        Só reprocessa a camada Gold (DuckDB batch)"
	@echo "  make serve       Sobe FastAPI (porta 8000) + Streamlit (porta 8501)"
	@echo "  make dashboard   Só sobe o dashboard Streamlit"
	@echo "  make test        Roda pytest"
	@echo "  make demo        Tudo: generate + pipeline + serve"
	@echo "  make reset       Remove data/ e reinicia do zero"
	@echo "  make docker-up   Sobe stack completa com Redpanda (Docker)"
	@echo "  make docker-down Derruba a stack Docker"

generate:
	@echo "==> Gerando datasets ($(N_SESSIONS) sessões)..."
	$(PYTHON) generate_all.py --n-sessions $(N_SESSIONS)

bronze:
	@echo "==> Processando Bronze (JSONL → Parquet)..."
	$(PYTHON) -m pipeline.bronze_writer --mode file

silver:
	@echo "==> Processando Silver (streaming micro-batch simulado)..."
	$(PYTHON) -m pipeline.silver_processor --mode file

gold:
	@echo "==> Processando Gold (DuckDB batch)..."
	$(PYTHON) -m pipeline.gold_batch

quality:
	@echo "==> Executando data quality checks..."
	$(PYTHON) -m pipeline.quality_checks

pipeline: bronze silver gold quality
	@echo "==> Pipeline completo."

serve:
	@echo "==> Subindo API (porta 8000) em background..."
	$(PYTHON) -m uvicorn serving.api:app --host 0.0.0.0 --port 8000 &
	@echo "==> Subindo dashboard Streamlit (porta 8501)..."
	$(PYTHON) -m streamlit run serving/dashboard.py --server.port 8501

dashboard:
	$(PYTHON) -m streamlit run serving/dashboard.py --server.port 8501

api:
	uvicorn serving.api:app --host 0.0.0.0 --port 8000 --reload

test:
	$(PYTHON) -m pytest tests/ -v

demo: generate pipeline
	@echo "==> Demo pronto. Subindo dashboard..."
	@echo "    API:       http://localhost:8000/docs"
	@echo "    Dashboard: http://localhost:8501"
	$(MAKE) serve

reset:
	@echo "==> Removendo data/..."
	rm -rf data/
	@echo "==> Pronto. Rode 'make demo' para reiniciar."

docker-up:
	docker compose up --build -d
	@echo "Console Redpanda: http://localhost:8080"

docker-down:
	docker compose down -v
