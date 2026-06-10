# Schema Compatibility Policy — Operação Maracanã

## Versioning strategy

Cada schema segue **semântica de versão monotônica** (`v1`, `v2`, `v3`…).  
A versão é embutida no nome do arquivo (`player_events_v2.json`) e, quando aplicável, no campo `schema_version` da mensagem.

## Compatibility modes por stream

| Stream | Modo | Justificativa |
|---|---|---|
| `player_events` | **BACKWARD** | Consumidores legados devem continuar funcionando quando campos novos são adicionados |
| `scte35_markers` | **FULL** | Schema pequeno e estável; upstream (packager) também precisaria atualizar |
| `content_metadata` | **BACKWARD** | CMS adiciona campos ao longo do tempo; pipelines downstream usam apenas o que conhecem |
| `ad_decisions` | **BACKWARD** | Ad server pode adicionar campos de billing sem quebrar analytics |

## Regras de evolução BACKWARD-compatible

1. **Adicionar campo opcional** → permitido. Deve ter `default` ou ser `nullable`.  
2. **Remover campo obrigatório** → **proibido** sem deprecation period (min. 2 sprints).  
3. **Renomear campo** → **proibido** diretamente; adicionar campo novo com nome novo, deprecar o antigo.  
4. **Mudar tipo** → **proibido** (ex.: `string → integer`). Criar versão nova do schema.  
5. **Restringir enum** → **proibido** (remover valor existente quebra leitores antigos).  
6. **Ampliar enum** → permitido; consumidores devem ter fallback para valores desconhecidos.

## Exemplo: field `network_type` (F6 — Schema Evolution)

```
v1 (sem network_type)          v2 (com network_type)
─────────────────────          ─────────────────────
{                              {
  "event_id": "...",             "event_id": "...",
  "session_id": "...",           "session_id": "...",
  ...                            ...
}                                "schema_version": "v2",
                                 "network_type": "wifi"  ← novo, opcional, default null
                               }
```

**Propagação end-to-end:**

```
Gerador  →  Producer  →  Tópico Kafka  →  Bronze (coluna nullable)
         →  Silver (agrega distribuição de network_type por CDN/device)
         →  Gold   (coluna network_type em gold_sessions)
         →  API    (endpoint /qoe expõe breakdown por network_type)
         →  Dashboard (painel "Network Type Distribution")
```

Consumidores v1 que não conhecem `network_type` simplesmente ignoram o campo  
(`additionalProperties: true` no schema v1 garante que a validação não quebra).

## Registro local (simulado)

Em produção, usaríamos **Confluent Schema Registry** (ou o nativo do Redpanda) com:

```
POST /subjects/player-events-value/versions
{"schema": "<JSON schema string>", "schemaType": "JSON"}
```

No ambiente local, `pipeline/schemas.py` implementa um registry em memória/arquivo  
que emula as operações de `register`, `get_latest`, e `check_compatibility`.

## Blocking CI check

O arquivo `tests/test_contracts.py` verifica compatibilidade entre versões em cada PR:
- Carrega `v(N-1)` e `vN` de cada schema.
- Tenta validar um payload v1 com o schema v2 — deve passar (BACKWARD).
- Testa que payload v2 com campo novo inválido falha conforme esperado.
