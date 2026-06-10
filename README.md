# Operação Maracanã — Telemetria de Audiência em Tempo Real

Pipeline híbrido batch + streaming para a final do Brasileirão 2026.

## Quickstart (sem Docker)

```bash
cd maracana

# 1. Instalar dependências
pip install -r requirements.txt

# 2. Gerar datasets sintéticos (500 sessões, ~5s)
make generate N_SESSIONS=500

# 3. Rodar pipeline completo (Bronze → Silver → Gold → Quality)
make pipeline

# 4. Subir dashboard (Streamlit na porta 8501) + API (FastAPI na porta 8000)
make serve
```

Abrir: http://localhost:8501 (dashboard) | http://localhost:8000/docs (API)

## Quickstart (com Docker + Redpanda)

```bash
# Sobe Redpanda + Console + todos os serviços do pipeline
make docker-up

# Console Redpanda: http://localhost:8080
# Dashboard:        http://localhost:8501
# API:              http://localhost:8000/docs
```

## Demo completo em 1 comando

```bash
make demo N_SESSIONS=500
```

Isso executa: `generate` → `bronze` → `silver` → `gold` → `quality` → `serve`.

---

## Stack de tecnologia

| Camada | Tecnologia | Por quê |
|---|---|---|
| Broker | **Redpanda** (Docker) | Kafka-compat, schema registry embutido, 1 container sem ZK |
| Bronze | **Parquet** via pyarrow | Zero deps além de pyarrow; imutável, particionado por dt |
| Silver | **Python micro-batch** | Sem JVM; latência p95 < 30s; fácil de depurar |
| Gold | **DuckDB** | SQL analítico in-process; 10–50x mais rápido que pandas |
| Serving | **FastAPI + Streamlit** | Ecosystem Python; rápido para prototipagem |
| Contratos | **JSON Schema** | Leve; tooling universal; BACKWARD compat verificável em CI |
| Quality | **Custom Python** | 6 checks em 4 dimensões; relatório JSON; exit code CI |

## Estrutura do projeto

```
maracana/
├── CONTRACTS/              # Schemas versionados (JSON Schema)
│   ├── player_events_v1.json
│   ├── player_events_v2.json  ← adiciona network_type (F6)
│   ├── scte35_markers_v1.json
│   ├── content_metadata_v1.json
│   ├── ad_decisions_v1.json
│   └── compat_policy.md
├── OBSERVABILITY/
│   ├── slos.yaml           # SLOs das 3 diretorias
│   └── checks.py           # Wrapper CLI para quality checks
├── generators/             # Gerador sintético (cópia do original)
├── pipeline/
│   ├── settings.py         # Config centralizada (config.yaml + env vars)
│   ├── schemas.py          # Registry local + validação + compat check
│   ├── producer.py         # JSONL → Kafka/Redpanda
│   ├── bronze_writer.py    # Kafka → Bronze Parquet (dedup + partition)
│   ├── silver_processor.py # Bronze → Silver (QoE + CCV + SCTE join)
│   ├── gold_batch.py       # Bronze → Gold (DuckDB, dedup SQL, joins)
│   └── quality_checks.py  # 6 data quality checks (4 dimensões)
├── serving/
│   ├── api.py              # FastAPI (7 endpoints)
│   └── dashboard.py        # Streamlit (5 painéis)
├── tests/
│   ├── test_contracts.py   # Schema loading + validação + compat
│   ├── test_silver.py      # Transformações Silver (QoE, dedup, SCTE join)
│   └── test_smoke.py       # End-to-end: generate → pipeline → quality
├── docker-compose.yml
├── Makefile
├── config.yaml
├── .env.example
├── DESIGN.md
└── RUNBOOK.md
```

## Comandos úteis

```bash
make generate          # Gera JSONL em data/raw/
make bronze            # Bronze Parquet (data/bronze/)
make silver            # Silver métricas (data/silver/)
make gold              # Gold DuckDB (data/gold/)
make quality           # 6 data quality checks
make test              # pytest (contratos + silver + smoke)
make dashboard         # Só o dashboard Streamlit
make api               # Só a FastAPI
make reset             # Remove data/ (recomeço limpo)
make docker-up         # Stack completa com Redpanda
make docker-down       # Para a stack Docker
```

## Variáveis de ambiente

Copie `.env.example` para `.env` e ajuste:

```bash
cp .env.example .env
```

| Variável | Default | Descrição |
|---|---|---|
| `N_SESSIONS` | 500 | Sessões a gerar (2000 = default do desafio) |
| `SIMULATION_MODE` | true | Sem Kafka — lê JSONL direto |
| `KAFKA_BOOTSTRAP_SERVERS` | localhost:19092 | Broker Redpanda |
| `LOG_LEVEL` | INFO | Nível de log |

## Datasets gerados

```
data/raw/
  player_events.jsonl     ~130k eventos (500 sessões)
  scte35_markers.jsonl    ~10 marcadores SCTE-35
  content_metadata.jsonl  ~51 conteúdos
  ad_decisions.jsonl      ~15k decisões de ad
```

## Features implementadas

| Feature | Status | Notas |
|---|---|---|
| F1 — Ingestão e contratos (Bronze) | ✅ | JSON Schema v1/v2; Parquet particionado; dedup |
| F2 — Streaming Silver (near RT) | ✅ | Micro-batch 30s; QoE 1min; CCV; SCTE join; p95 < 30s |
| F3 — Batch Gold (fonte da verdade) | ✅ | DuckDB; dedup SQL; join 3-way; gold_sessions/ccv/ad_impact |
| F4 — Serving + Dashboard | ✅ | FastAPI 7 endpoints; Streamlit 5 painéis; alertas CDN-B |
| F5 — Observabilidade | ✅ | 6 checks; 4 dimensões; SLOs YAML; 1 check runtime; runbook |
| F6 — Schema Evolution | ✅ | network_type propagado Bronze→Silver→Gold→API→Dashboard |

## Anomalias tratadas

| Anomalia | Estratégia implementada |
|---|---|
| Out-of-order 15s | Watermark 15s no Silver; Gold sem restrição |
| Duplicatas ~1% | Set de event_ids no Bronze; `ROW_NUMBER()` no Gold |
| Schema v2 (network_type) | Coluna nullable; validação BACKWARD compat em CI |
| Burst cdn-b [60-75min] | QC-06 detecta; alerta no dashboard (vermelho) |
| Clock skew ±5s | Event-time preservado; ingestion-time para windowing |

## Uso de IA

Este projeto foi desenvolvido com assistência do **Claude (Anthropic)**:
- Estruturação inicial da arquitetura e escolha de stack
- Geração de boilerplate (schemas JSON, SQL DuckDB, fixtures de teste)
- Revisão de lógica de dedup e cálculo de QoE

O código foi revisado, testado e ajustado ao longo do processo. Todas as decisões de design, trade-offs e priorização de features são de autoria própria e discutidas no `DESIGN.md`.

## Limitações conhecidas

1. **Modo Kafka requer Docker** — sem Docker, modo file (simulação) funciona completamente
2. **Silver em modo file é batch, não streaming real** — processa Bronze completa de uma vez
3. **Estado Silver não sobrevive a restarts** — em produção, usaria Flink com RocksDB
4. **Gold sem time-travel** — Parquet puro não tem snapshot history; usaria Iceberg em produção
5. **Dashboard sem autenticação** — para demonstração; em produção, OAuth2 via FastAPI

## Tempo gasto

~8 horas de trabalho efetivo, distribuídas em:
- 1h: leitura do desafio + decisões de stack
- 2h: pipeline Bronze + Silver
- 1.5h: Gold (DuckDB SQL)
- 1h: Serving (FastAPI + Streamlit)
- 1h: Contratos + observabilidade
- 1h: Testes + documentação (DESIGN.md, RUNBOOK.md, README.md)
- 0.5h: revisão final + Makefile/Docker
