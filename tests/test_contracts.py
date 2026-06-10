"""test_contracts.py — testes de contrato e compatibilidade de schema.

Verifica:
  1. Schemas carregam sem erro
  2. Payload v1 válido segundo schema v1
  3. Payload v1 continua válido segundo schema v2 (BACKWARD compat)
  4. Payload v2 (com network_type) é válido segundo schema v2
  5. check_backward_compatibility detecta violações corretamente
  6. Schemas têm campos obrigatórios definidos
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from pipeline.schemas import (
    check_backward_compatibility,
    get_schema,
    list_schemas,
    validate,
)

CONTRACTS_DIR = Path(__file__).parent.parent / "CONTRACTS"

# ── Payloads de referência ───────────────────────────────────────────────────

PLAYER_EVENT_V1 = {
    "event_id": "8f3c1b2e-0000-4000-a000-000000000001",
    "session_id": "a1b2c3d4-0000-4000-a000-000000000002",
    "user_id": "9f8e7d6c5b4a3210",
    "timestamp": "2026-05-20T22:14:33.812Z",
    "event_type": "heartbeat",
    "content_id": "live-brasileirao-final-2026",
    "is_live": True,
    "device": {"type": "smart_tv", "model": "LG-OLED-2024", "os": "webOS", "app_version": "1.42.0"},
    "geo": {"region": "SE", "state": "RJ", "city": "Rio de Janeiro", "isp": "isp-vivo"},
    "cdn": "cdn-a",
    "bitrate_kbps": 5800,
    "buffer_length_ms": 12000,
    "playhead_position_s": 4823,
    "error_code": None,
}

PLAYER_EVENT_V2 = {
    **PLAYER_EVENT_V1,
    "schema_version": "v2",
    "network_type": "wifi",
}

SCTE35_MARKER = {
    "marker_id": "e1d2c3b4-0000-4000-a000-000000000003",
    "channel": "live-brasileirao-final-2026",
    "splice_command": "splice_insert",
    "event_id_scte": 1003,
    "out_of_network": True,
    "pts_time": 459000000,
    "wallclock": "2026-05-20T22:14:30.000Z",
    "duration_s": 60,
    "break_type": "commercial",
}

CONTENT_METADATA = {
    "content_id": "live-brasileirao-final-2026",
    "title": "Final do Brasileirão 2026 — AO VIVO",
    "genre": "sports",
    "is_live": True,
    "is_premium": True,
    "scheduled_start_utc": "2026-05-20T21:45:00.000Z",
    "rights_territories": ["BR"],
    "classification": "L",
    "ad_pod_policy": "midroll_dynamic_ssai",
    "language": "pt-BR",
}

AD_DECISION = {
    "decision_id": "d1e2f3a4-0000-4000-a000-000000000004",
    "marker_id": "e1d2c3b4-0000-4000-a000-000000000003",
    "event_id_scte": 1003,
    "channel": "live-brasileirao-final-2026",
    "user_id_anon": "u-9f8e7d6c5b4a",
    "slot_index": 0,
    "creative_id": "c1d2e3f4-0000-4000-a000-000000000005",
    "creative_duration_s": 30,
    "advertiser_id": "adv-001",
    "advertiser_name": "Cervejaria Brahma",
    "price_cpm_brl": 78.42,
    "served_ts": "2026-05-20T22:14:30.000Z",
    "ssai_provider": "adserver-internal",
}


# ── Testes de carregamento de schema ─────────────────────────────────────────

class TestSchemaLoading:
    def test_contracts_dir_exists(self):
        assert CONTRACTS_DIR.exists(), f"CONTRACTS/ não encontrado: {CONTRACTS_DIR}"

    def test_all_schema_files_exist(self):
        expected = [
            "player_events_v1.json",
            "player_events_v2.json",
            "scte35_markers_v1.json",
            "content_metadata_v1.json",
            "ad_decisions_v1.json",
        ]
        for filename in expected:
            path = CONTRACTS_DIR / filename
            assert path.exists(), f"Schema não encontrado: {filename}"

    def test_schemas_are_valid_json(self):
        for filename in CONTRACTS_DIR.glob("*.json"):
            with filename.open("r", encoding="utf-8") as f:
                data = json.load(f)
            assert "$schema" in data or "type" in data, f"{filename.name} parece inválido"

    def test_get_schema_returns_dict(self):
        schema = get_schema("player-events")
        assert isinstance(schema, dict)
        assert "properties" in schema

    def test_list_schemas_covers_all_topics(self):
        schemas = list_schemas()
        expected_topics = {"player-events", "scte35-markers", "content-metadata", "ad-decisions"}
        assert expected_topics == set(schemas.keys())


# ── Testes de validação de payload ───────────────────────────────────────────

class TestPayloadValidation:
    def test_player_event_v1_is_valid(self):
        ok, msg = validate(PLAYER_EVENT_V1, "player-events")
        assert ok, f"player_event_v1 inválido: {msg}"

    def test_player_event_v2_is_valid(self):
        ok, msg = validate(PLAYER_EVENT_V2, "player-events")
        assert ok, f"player_event_v2 inválido: {msg}"

    def test_scte35_marker_is_valid(self):
        ok, msg = validate(SCTE35_MARKER, "scte35-markers")
        assert ok, f"scte35_marker inválido: {msg}"

    def test_content_metadata_is_valid(self):
        ok, msg = validate(CONTENT_METADATA, "content-metadata")
        assert ok, f"content_metadata inválido: {msg}"

    def test_ad_decision_is_valid(self):
        ok, msg = validate(AD_DECISION, "ad-decisions")
        assert ok, f"ad_decision inválido: {msg}"

    def test_missing_required_field_fails(self):
        bad = dict(PLAYER_EVENT_V1)
        del bad["event_id"]
        ok, msg = validate(bad, "player-events")
        assert not ok, "Deveria ter falhado com event_id ausente"

    def test_invalid_event_type_fails(self):
        bad = {**PLAYER_EVENT_V1, "event_type": "invalid_type"}
        ok, msg = validate(bad, "player-events")
        assert not ok, "Deveria ter falhado com event_type inválido"

    def test_invalid_network_type_fails(self):
        bad = {**PLAYER_EVENT_V2, "network_type": "5g"}  # não está no enum
        ok, msg = validate(bad, "player-events")
        assert not ok, "Deveria ter falhado com network_type inválido"


# ── Testes de compatibilidade BACKWARD ───────────────────────────────────────

class TestSchemaCompatibility:
    def test_v2_is_backward_compatible_with_v1(self):
        """Payload v1 deve ser válido segundo schema v2 (BACKWARD compat)."""
        v2_schema = json.loads((CONTRACTS_DIR / "player_events_v2.json").read_text())
        try:
            import jsonschema
            jsonschema.validate(instance=PLAYER_EVENT_V1, schema=v2_schema)
        except ImportError:
            pytest.skip("jsonschema não instalado")
        except jsonschema.ValidationError as e:
            pytest.fail(f"v1 payload falhou no schema v2 (violação BACKWARD compat): {e.message}")

    def test_check_backward_compatibility_passes_for_v1_to_v2(self):
        ok, errors = check_backward_compatibility("player_events_v1.json", "player_events_v2.json")
        assert ok, f"Falha de compatibilidade detectada: {errors}"

    def test_check_backward_compatibility_detects_breaking_change(self):
        """Simula adição de campo obrigatório — deve falhar."""
        import tempfile, os
        old = {"$schema": "...", "type": "object", "required": ["field_a"],
               "properties": {"field_a": {"type": "string"}}}
        new = {"$schema": "...", "type": "object", "required": ["field_a", "field_b"],
               "properties": {"field_a": {"type": "string"}, "field_b": {"type": "string"}}}

        from pipeline.schemas import _CONTRACTS_DIR, _SCHEMA_CACHE
        # Injeta temporariamente no cache
        _SCHEMA_CACHE["_test_old.json"] = old
        _SCHEMA_CACHE["_test_new.json"] = new
        ok, errors = check_backward_compatibility("_test_old.json", "_test_new.json")
        # Cleanup
        _SCHEMA_CACHE.pop("_test_old.json", None)
        _SCHEMA_CACHE.pop("_test_new.json", None)

        assert not ok, "Deveria ter detectado breaking change (campo obrigatório novo)"
        assert any("obrigatório" in e for e in errors)

    def test_scte35_schema_has_required_fields(self):
        schema = json.loads((CONTRACTS_DIR / "scte35_markers_v1.json").read_text())
        required = set(schema.get("required", []))
        expected = {"marker_id", "channel", "break_type", "wallclock", "duration_s"}
        assert expected.issubset(required), f"Campos obrigatórios ausentes: {expected - required}"


# ── Testes de estrutura do schema ─────────────────────────────────────────────

class TestSchemaStructure:
    def test_player_events_v2_has_network_type(self):
        schema = json.loads((CONTRACTS_DIR / "player_events_v2.json").read_text())
        assert "network_type" in schema["properties"], "network_type ausente no schema v2"

    def test_network_type_has_null_allowed(self):
        schema = json.loads((CONTRACTS_DIR / "player_events_v2.json").read_text())
        nt = schema["properties"]["network_type"]
        assert None in nt.get("enum", []) or "null" in str(nt.get("type", "")), \
            "network_type deve aceitar null (compat BACKWARD com eventos v1)"

    def test_player_events_v1_does_not_require_network_type(self):
        schema = json.loads((CONTRACTS_DIR / "player_events_v1.json").read_text())
        required = schema.get("required", [])
        assert "network_type" not in required, "network_type não deve ser obrigatório no schema v1"
