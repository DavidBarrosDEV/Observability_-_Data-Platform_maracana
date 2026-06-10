# RUNBOOK — Operação Maracanã

Runbook de incidentes para o pipeline de telemetria de audiência.

---

## Incidente #1 — Broker down por 30 minutos

### Sintomas
- Producer falha com `NoBrokersAvailable` ou `KafkaTimeoutError`
- Silver não recebe novos eventos (janelas ficam vazias)
- Dashboard mostra CCV zerado ou estável (sem updates)
- Alerta: `SLO-01 Silver Latency p95 > 30s`

### Impacto
- **Diretoria Comercial**: perde near real-time por duração da indisponibilidade
- **Diretoria de Produto**: QoE das últimas janelas indisponível
- **Financeiro**: sem impacto direto (batch Gold usa Bronze já persistida)

### Passos de resposta

**1. Confirmar o incidente**
```bash
# Verificar saúde do Redpanda
docker exec maracana-redpanda rpk cluster health

# Ver logs do producer
docker logs maracana-producer --tail 50

# Verificar conectividade
nc -zv localhost 19092
```

**2. Contenção imediata (< 5 min)**
- Não tomar ação no broker — pode piorar (split-brain)
- Parar o producer para evitar retry storms:
  ```bash
  docker stop maracana-producer
  ```
- Notificar a diretoria comercial que updates de CCV estão pausados

**3. Recovery do broker**
```bash
# Restart do Redpanda (tenta recuperação automática do log)
docker restart maracana-redpanda

# Aguardar health check
docker exec maracana-redpanda rpk cluster health

# Verificar que tópicos existem
docker exec maracana-redpanda rpk topic list
```

**4. Replay automático (at-least-once garantido)**

O producer lê os arquivos JSONL completos a cada execução. Ao restartar,
ele **re-publica todos os eventos desde o início** do arquivo. O Bronze Consumer
aplica dedup por `event_id`, então mensagens re-entregues não geram duplicatas na Bronze.

```bash
# Reinicia o producer — replay automático dos JSONL
docker start maracana-producer

# Ou em modo file (sem broker) para garantir Bronze completa
make bronze
```

**5. Verificação pós-recovery**
```bash
# Verificar que Bronze foi completada
ls -la data/bronze/player_events/

# Rodar Silver para compensar janelas perdidas
make silver

# Quality check
make quality
```

**6. Causa-raiz e post-mortem**
- Checar OOM do container (Redpanda precisa de >= 512MB)
- Verificar disco cheio (`docker system df`)
- Documentar duração e impacto no log de incidentes

### Garantias de recovery

| Camada | Estratégia | Garantia |
|---|---|---|
| Bronze | Replay JSONL + dedup event_id | At-least-once entrega, exactly-once na Bronze |
| Silver | Reprocessa Bronze completa | Idempotente (mesmo input → mesmo output) |
| Gold | Recomputa com DuckDB | Idempotente bit-a-bit |

### Como evitar

- Configurar Redpanda com replication factor >= 2 (requer múltiplos nodes)
- Health check do broker a cada 15s com alerta automático
- Producer com retry exponential backoff (já implementado em `pipeline/producer.py`)

---

## Incidente #2 — Schema drift detectado em produção

### Sintomas
- Logs do Silver mostram: `[QC-SCHEMA] X eventos v2 sem campo network_type`
- Alerta `SLO-08 Schema Evolution Detection` disparado
- Alguns campos chegam com tipo inesperado (ex.: `bitrate_kbps` como string)
- Validação jsonschema falha em > 0.1% dos eventos

### Impacto
- Campos inválidos descartados silenciosamente ou causando erros de cast no DuckDB
- Métricas de QoE incorretas se `bitrate_kbps` inválido
- Potencial falha de join se `event_id` muda de formato

### Passos de resposta

**1. Confirmar e isolar**
```bash
# Ver últimos eventos com erro de schema
python -c "
import json
from pipeline.schemas import validate
with open('data/raw/player_events.jsonl') as f:
    errors = []
    for i, line in enumerate(f):
        evt = json.loads(line)
        ok, msg = validate(evt, 'player-events')
        if not ok:
            errors.append({'line': i, 'event_id': evt.get('event_id'), 'error': msg})
        if i > 10000: break
print(f'{len(errors)} erros nos primeiros 10k eventos')
for e in errors[:5]:
    print(e)
"
```

**2. Verificar compatibilidade com nova versão do schema**
```bash
# Testar se novo campo quebra schema v1
python -c "
from pipeline.schemas import check_backward_compatibility
ok, errors = check_backward_compatibility('player_events_v1.json', 'player_events_v2.json')
print('Compatible:', ok)
for e in errors:
    print(' -', e)
"
```

**3. Decisão: accept ou reject**

| Situação | Ação |
|---|---|
| Campo novo opcional (BACKWARD compat) | Aceitar; criar schema v(N+1); anunciar para consumers |
| Campo obrigatório adicionado | Rejeitar — quebra consumers; negociar com upstream |
| Tipo mudou (string→int) | Rejeitar — hard breaking change; rollback upstream |
| Enum expandido com valor novo | Aceitar com fallback; atualizar documentação |

**4. Se aceitar — propagar schema evolution**
```bash
# 1. Criar novo schema versionado
cp CONTRACTS/player_events_v2.json CONTRACTS/player_events_v3.json
# Editar player_events_v3.json com o novo campo

# 2. Atualizar o registry local
# Editar pipeline/schemas.py: _TOPIC_SCHEMA_MAP["player-events"] = "player_events_v3.json"

# 3. Rodar testes de contrato
pytest tests/test_contracts.py -v

# 4. Reprocessar Silver + Gold para incluir novo campo
make silver gold
```

**5. Se rejeitar — bloquear eventos inválidos**
```bash
# O producer já valida schemas antes de publicar.
# Para rejeição mais agressiva, ativar modo strict:
export SCHEMA_VALIDATION_STRICT=true
# Eventos inválidos vão para dead-letter queue (configurar no producer)
```

**6. Comunicação**
- Notificar squads upstream sobre o schema drift detectado
- Documentar em ADR (Architecture Decision Record) no `DESIGN.md`
- Atualizar `CONTRACTS/compat_policy.md` se a política mudou

### Como evitar

- CI com `pytest tests/test_contracts.py` bloqueando PRs incompatíveis
- Schema registry obrigatório para novas versões (Confluent/Redpanda Schema Registry)
- Contrato de compatibilidade assinado entre producer e consumers antes do deploy
- Alertas de schema drift em runtime já implementados no Silver (`[QC-SCHEMA]`)

---

## Checklist geral de incidente

- [ ] Confirmar sintoma com dados (logs, métricas)
- [ ] Estimar impacto (quais diretorias, qual SLO violado)
- [ ] Contenção imediata (< 5 min)
- [ ] Recovery (< 30 min)
- [ ] Verificação pós-recovery (`make quality`)
- [ ] Post-mortem em 48h (causa-raiz, prevenção)
- [ ] Atualizar este runbook se a procedure mudou
