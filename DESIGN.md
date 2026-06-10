# DESIGN.md — Operação Maracanã

## Visão geral

Pipeline híbrido (batch + streaming) para telemetria de audiência da final do Brasileirão 2026. Atende três diretorias com latências e garantias diferentes.

---

## Diagrama de Arquitetura

```
                        ┌─────────────────────────────────────────────────────┐
                        │                  DATA SOURCES                       │
                        │  player_events.jsonl  scte35_markers.jsonl          │
                        │  content_metadata.jsonl  ad_decisions.jsonl         │
                        └───────────────────┬─────────────────────────────────┘
                                            │
                                    ┌───────▼───────┐
                                    │   PRODUCER    │
                                    │ schema valid  │
                                    │ + at-least-   │
                                    │ once publish  │
                                    └───────┬───────┘
                                            │ Kafka/Redpanda Topics
                          ┌─────────────────┼────────────────────┐
                          │                 │                     │
                   ┌──────▼──────┐  ┌───────▼──────┐  ┌─────────▼─────┐
                   │  player-    │  │ scte35-      │  │ content-meta  │
                   │  events     │  │ markers      │  │ ad-decisions  │
                   └──────┬──────┘  └───────┬──────┘  └─────────┬─────┘
                          │                 │                    │
                   ┌──────▼─────────────────▼────────────────────▼──────┐
                   │               BRONZE CONSUMER                       │
                   │  • dedup por event_id (set em memória)              │
                   │  • aplanar nested (device{}, geo{})                 │
                   │  • adicionar _ingested_at, _partition_dt            │
                   │  • Parquet particionado: stream/dt=YYYY-MM-DD/      │
                   │  • imutável: nunca sobrescreve arquivo existente    │
                   └───────────────────┬─────────────────────────────────┘
                                       │
                     ┌─────────────────┼───────────────────────────────┐
                     │                 │                               │
              ┌──────▼──────┐         │                      ┌────────▼───────┐
              │   SILVER    │         │                      │   GOLD BATCH   │
              │  PROCESSOR  │         │                      │    (DuckDB)    │
              │  micro-batch│         │                      │  full-day      │
              │  30s flush  │         │                      │  dedup global  │
              │  QoE 1min   │         │                      │  join 3-way    │
              │  CCV/region │         │                      │  Gold tables   │
              │  SCTE join  │         │                      └────────┬───────┘
              │  QC runtime │         │                               │
              └──────┬──────┘         │                               │
                     │                │                               │
              ┌──────▼──────┐         │                      ┌────────▼───────┐
              │   SILVER    │         │                      │      GOLD      │
              │  Parquet    │         │                      │   Parquet      │
              │ session_    │         │                      │ gold_sessions  │
              │ metrics     │         │                      │ gold_ccv       │
              │ ccv_by_     │         │                      │ gold_ad_impact │
              │ window      │         │                      │ gold_network_  │
              └──────┬──────┘         │                      │ type (F6)      │
                     │                │                      └────────┬───────┘
                     └────────────────┴───────────────────────────────┘
                                            │
                              ┌─────────────▼──────────────┐
                              │         SERVING             │
                              │  FastAPI /ccv /qoe          │
                              │  /alerts /commercial        │
                              │  /network-type /health      │
                              │                             │
                              │  Streamlit Dashboard        │
                              │  • CCV por região           │
                              │  • Rebuf ratio por CDN      │
                              │  • ALERTA CDN-B             │
                              │  • Impacto comercial SCTE35 │
                              │  • Network type dist (F6)   │
                              └─────────────────────────────┘
```

---

## Decisões de Stack e Trade-offs

### Broker: Redpanda (vs Kafka)

**Escolhi Redpanda porque:**
- API 100% Kafka-compatible — zero mudanças nos producers/consumers
- Deploy local em 1 container sem ZooKeeper (Kafka precisa de 2 containers mínimo)
- Schema Registry embutido — sem serviço adicional
- Console UI incluso (http://localhost:8080)

**Trade-off:** Redpanda ainda está amadurecendo. Para 50M CCV simultâneos, Kafka com 20+ brokers seria mais testado em batalha. Para este desafio (local demo), Redpanda é a escolha correta.

---

### Bronze: Parquet local (vs Iceberg/Delta)

**Escolhi Parquet puro porque:**
- Zero dependências externas — `pip install pyarrow` é suficiente
- Reprodutível: `make bronze` funciona sem Spark, sem catálogo Hive
- Particionamento manual `dt=YYYY-MM-DD` suficiente para o volume do take-home

**O que abriria mão:** sem time-travel, sem schema evolution automático, sem ACID. Para produção com 8M CCV, **usaria Apache Iceberg** com:
- `MERGE INTO` para upserts idempotentes
- `time_travel` para auditar o estado da Gold em qualquer momento
- `schema evolution` gerenciada pelo catálogo (Glue, Nessie, Polaris)

**Imutabilidade garantida por design:** cada run gera um novo arquivo com timestamp. Bronze nunca é sobrescrita.

---

### Silver: Micro-batch Python (vs Flink/Bytewax)

**Escolhi micro-batch Python porque:**
- Flink requer JVM + cluster — adiciona 3min ao `docker compose up`
- Bytewax é Pythonic e leve, mas ainda tem breaking APIs frequentes
- Micro-batch de 30s atinge p95 < 30s latency (SLO-01) sem overhead de framework

**Como funciona:**
1. Consumer lê tópico Kafka a cada 30s
2. Mantém `SessionState` em memória por `session_id`
3. A cada 60s, fecha a janela e computa métricas de QoE
4. Flush para Silver Parquet

**Late data:** watermark de 15s (`silver_allowed_lateness_s`). Eventos com `timestamp` mais de 15s atrasados que o watermark atual vão para side output (logados, não descartados). Em produção com Flink, usaríamos `allowedLateness` nativo.

**Clock skew:** os timestamps reportados pelo player têm ±5s de skew. Na Silver, usamos o `_ingested_at` (timestamp de ingestão) como substituto confiável para windowing. O timestamp original do evento (`event_time`) é preservado para análise histórica na Gold.

---

### Gold: DuckDB (vs Spark/Trino)

**Escolhi DuckDB porque:**
- Roda in-process, sem cluster — `pip install duckdb`
- SQL ANSI completo com window functions, GROUP BY ROLLUP, etc.
- Lê Parquet nativamente com pushdown de predicados
- 10–50x mais rápido que pandas para agregações analíticas

**Para 8M CCV → 50M:** DuckDB escala bem até ~100GB single-node. Para petabytes, migraria para **Spark on Databricks/EMR** com a mesma lógica SQL.

**Idempotência:** a query de Gold usa `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at)` para dedup global. Reprocessar a Bronze N vezes produz o mesmo Gold (a menos de `_processed_at` nos metadados).

---

### Garantias: Exactly-once vs At-least-once

| Camada | Garantia | Justificativa |
|---|---|---|
| Producer → Broker | At-least-once | `acks="all"` + retries; producer pode re-enviar em crash |
| Bronze | Exactly-once (dedup) | Set de event_ids em memória; idempotente em replay |
| Silver (streaming) | At-least-once | Pode processar evento duas vezes se worker cai no meio do flush |
| Gold (batch) | Exactly-once (dedup SQL) | `ROW_NUMBER()` garante 1 linha por event_id |
| Dashboard | Read-only | Sem garantias de escrita necessárias |

Exactly-once end-to-end em streaming requer **Kafka Transactions** + **sink transacional**. No take-home, demonstro o conceito via dedup determinístico. Em produção, usaria Flink com `TwoPhaseCommitSinkFunction` ou Kafka Streams com EOS.

---

## Reconciliação Batch vs Streaming

**Por que existem duas camadas?**

| Dimensão | Silver (streaming) | Gold (batch) |
|---|---|---|
| Latência | < 30s | ~6h (próximo dia) |
| Cobertura | Janela de 30s | Dia completo |
| Dedup | Best-effort (memória) | Global (SQL) |
| Joins | SCTE-35 only | Content + Ad Decisions |
| Uso | Decisões em tempo real | Faturamento, auditoria |

**Quando vão divergir:**

1. **Late data > 15s:** Silver ignora, Gold inclui. CCV pode diferir em até 2%.
2. **Crash do Silver worker:** janela pode ter evento a menos. Gold tem tudo.
3. **Schema v2 inesperado:** Silver loga warning e continua; Gold processa com coluna nullable.
4. **Burst de duplicatas (broker restart):** Silver pode contar sessão 2x; Gold deduplica com SQL.

**Reconciliação:**
- Relatório diário comparando CCV Silver vs Gold por janela de 1min
- Divergência esperada: < 2% por late data
- Divergência > 5% → alerta automático → investigar crash de worker ou burst de dupes

---

## Anomalias propositais e como lidamos

| Anomalia | Estratégia |
|---|---|
| Out-of-order até 15s | Watermark de 15s no Silver; Gold processa em order natural |
| Duplicatas ~1% | Set em memória no Bronze; `ROW_NUMBER()` no Gold |
| Schema v2 (network_type) | Coluna nullable em todo o stack; BACKWARD compat validado em CI |
| Burst cdn-b [60-75min] | Check QC-06 detecta e alerta; runbook define failover |
| Clock skew ±5s | Event-time preservado; ingestion-time usado para windowing |

---

## LGPD — Pseudonimização

O `user_id` chega **já pseudonimizado** pela aplicação cliente (SHA-256 truncado, 16 chars hex). A chave de mapeamento `user_id_real → user_id_anon` vive em um **KMS/Vault** gerenciado pelo time de privacidade, fora do alcance do pipeline de analytics.

**Onde fica o ponto de pseudonimização:**
```
App Cliente → SDK de privacidade (pseudonimiza) → Evento com user_id_anon → Pipeline
```

**O pipeline nunca vê o user_id real.** `ad_decisions.user_id_anon` é independente (não casa com `player_events.user_id` por design do ad server — intencionalmente sem linkabilidade direta).

---

## Late-arriving data — Estratégia

- **Watermark:** `max(event_time) - 15s` por partição de sessão
- **Allowed lateness:** eventos até 15s além do watermark são aceitos; acima, side-output
- **Re-emissão:** janelas Silver podem ser re-emitidas via `make silver` (idempotente)
- **Gold:** sem watermark — processa tudo da Bronze (inclui late data)
- **Reconciliação:** script compara Silver vs Gold para janelas afetadas

---

## Estimativa de custo (qualitativa)

**Gargalo dominante para 8M CCV:**

| Componente | Escala atual | 8M CCV | Gargalo |
|---|---|---|---|
| Producer | 500k evt/run | ~8M evt/h | **CPU serialização** |
| Broker | 1 node | 20+ brokers | Throughput de rede |
| Bronze | Parquet local | S3 + Iceberg | I/O de disco |
| Silver | 1 processo | 50+ workers (Flink) | **Memória de state** |
| Gold | DuckDB | Spark 50+ nodes | CPU de agregação |
| Dashboard | Streamlit | CDN + cache Redis | Conexões concorrentes |

O gargalo dominante em streaming é **memória de state** — manter `SessionState` de 8M sessões simultâneas requer ~16–40 GB RAM (depende da estrutura). Solução: usar RocksDB backend (Flink) ou Redis para state externo.

---

## Se eu tivesse mais 2 semanas

Em ordem de impacto:

1. **Flink SQL para Silver** — substituir o micro-batch Python por Flink CDC + SQL declarativo. Daria exactly-once nativo, checkpointing automático e escalabilidade horizontal sem código adicional.

2. **Apache Iceberg para Bronze/Gold** — time-travel, schema evolution gerenciada pelo catálogo, e ACID para upserts. Permitiria `ROLLBACK TO VERSION` em caso de Gold corrompida.

3. **OpenLineage para lineage** — instrumentar producer, Silver e Gold com emissão de eventos OpenLineage para Marquez. A diretoria comercial poderia rastrear "este número de CCV veio de quais eventos raw?"

4. **Catálogo de dados (DataHub)** — registrar os 4 streams + Gold tables como assets com documentação, owners e SLOs vinculados. Self-service para outros squads.

5. **Detecção de anomalia ML** — z-score rolling em `rebuffering_ratio` por CDN. Em vez de threshold fixo de 20%, detectar degradação 3σ acima da média histórica dos últimos 7 jogos.

6. **CI completo com schema compat** — GitHub Actions rodando `test_contracts.py` em todo PR que toca `CONTRACTS/`. Bloquear merge se quebrar BACKWARD compat.

7. **Exactly-once end-to-end** — Kafka Transactions no producer + `TwoPhaseCommitSinkFunction` no Silver. Hoje temos exactly-once na Gold (via SQL) mas apenas at-least-once no streaming.
