"""schemas.py — registry local de schemas JSON + validação + check de compatibilidade."""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

try:
    import jsonschema
    _HAS_JSONSCHEMA = True
except ImportError:
    _HAS_JSONSCHEMA = False

log = logging.getLogger(__name__)

_CONTRACTS_DIR = Path(__file__).parent.parent / "CONTRACTS"

# Mapeamento tópico → schema file (versão mais recente)
_TOPIC_SCHEMA_MAP: dict[str, str] = {
    "player-events":    "player_events_v2.json",  # v2 é BACKWARD-compat com v1
    "scte35-markers":   "scte35_markers_v1.json",
    "content-metadata": "content_metadata_v1.json",
    "ad-decisions":     "ad_decisions_v1.json",
}

_SCHEMA_CACHE: dict[str, dict] = {}


def _load_schema(filename: str) -> dict:
    if filename not in _SCHEMA_CACHE:
        path = _CONTRACTS_DIR / filename
        _SCHEMA_CACHE[filename] = json.loads(path.read_text(encoding="utf-8"))
    return _SCHEMA_CACHE[filename]


def get_schema(topic: str) -> dict | None:
    filename = _TOPIC_SCHEMA_MAP.get(topic)
    if not filename:
        return None
    return _load_schema(filename)


def validate(record: dict[str, Any], topic: str) -> tuple[bool, str]:
    """Valida um record contra o schema do tópico. Retorna (ok, mensagem)."""
    if not _HAS_JSONSCHEMA:
        return True, "jsonschema not installed — skipping validation"
    schema = get_schema(topic)
    if schema is None:
        return True, f"no schema for topic {topic}"
    try:
        jsonschema.validate(instance=record, schema=schema)
        return True, "ok"
    except jsonschema.ValidationError as e:
        return False, e.message
    except Exception as e:
        return False, str(e)


def check_backward_compatibility(old_schema_file: str, new_schema_file: str) -> tuple[bool, list[str]]:
    """Verifica se new_schema é BACKWARD-compatible com old_schema.

    BACKWARD = mensagens escritas com old_schema são válidas em new_schema.
    Checamos heuristicamente:
    1. Nenhum campo 'required' do old foi removido em new.
    2. Nenhum campo existente mudou de tipo.
    3. Novos campos obrigatórios não foram adicionados.
    """
    old = _load_schema(old_schema_file)
    new = _load_schema(new_schema_file)
    errors = []

    old_required = set(old.get("required", []))
    new_required = set(new.get("required", []))
    old_props = old.get("properties", {})
    new_props = new.get("properties", {})

    # Campos obrigatórios antigos não podem desaparecer
    for field in old_required:
        if field not in new_props and field not in new_required:
            errors.append(f"Campo obrigatório '{field}' removido de new schema")

    # Novos campos obrigatórios não podem ser adicionados (quebra leitores antigos)
    added_required = new_required - old_required
    if added_required:
        errors.append(f"Novos campos obrigatórios adicionados: {added_required} — quebra BACKWARD compat")

    # Mudança de tipo em campos existentes
    for field, old_def in old_props.items():
        if field in new_props:
            new_def = new_props[field]
            old_type = old_def.get("type")
            new_type = new_def.get("type")
            if old_type and new_type and old_type != new_type:
                # Permitido: string→[string,null] (tornando nullable)
                if isinstance(new_type, list) and old_type in new_type:
                    continue
                errors.append(f"Tipo do campo '{field}' mudou: {old_type} → {new_type}")

    return len(errors) == 0, errors


def list_schemas() -> dict[str, str]:
    """Retorna mapeamento tópico → schema file registrado."""
    return dict(_TOPIC_SCHEMA_MAP)
