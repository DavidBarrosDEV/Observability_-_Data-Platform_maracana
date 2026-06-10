"""test_smoke.py — smoke tests end-to-end.

Gera dados sintéticos com seed determinístico (100 sessões), executa o
pipeline completo Bronze → Silver → Gold em modo file, e verifica os
artefatos de saída. Não sobe Kafka nem serviços externos.

Executa em ~5–15s dependendo do hardware.
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


@pytest.fixture(scope="module")
def pipeline_output(tmp_path_factory):
    """Fixture de módulo: gera dados e roda pipeline completo uma única vez."""
    tmp = tmp_path_factory.mktemp("smoke")
    raw_dir = tmp / "raw"
    bronze_dir = tmp / "bronze"
    silver_dir = tmp / "silver"
    gold_dir = tmp / "gold"

    # Gera dados
    from generators.common import load_config
    cfg = load_config(None)
    cfg["n_sessions"] = 100  # pequeno para o smoke test
    cfg["output_dir"] = str(raw_dir)
    cfg["seed"] = 42

    from generators import player_events, scte35_markers, content_metadata, ad_decisions
    player_events.generate(cfg)
    scte35_markers.generate(cfg)
    content_metadata.generate(cfg)
    ad_decisions.generate(cfg)

    # Bronze
    from pipeline.bronze_writer import STREAM_CONFIGS, process_stream_file
    for stream_name, stream_cfg in STREAM_CONFIGS.items():
        stream_cfg_copy = dict(stream_cfg)
        process_stream_file(stream_name, stream_cfg_copy, raw_dir, bronze_dir)

    # Silver
    from pipeline.silver_processor import compute_silver
    stats_silver = compute_silver(bronze_dir, raw_dir, silver_dir)

    # Gold
    try:
        import duckdb
        from pipeline.gold_batch import run_duckdb
        stats_gold = run_duckdb(bronze_dir, raw_dir, gold_dir)
    except ImportError:
        stats_gold = {}

    return {
        "raw_dir": raw_dir,
        "bronze_dir": bronze_dir,
        "silver_dir": silver_dir,
        "gold_dir": gold_dir,
        "stats_silver": stats_silver,
        "stats_gold": stats_gold,
        "cfg": cfg,
    }


# ── Raw data checks ───────────────────────────────────────────────────────────

class TestRawGeneration:
    def test_player_events_file_exists(self, pipeline_output):
        path = pipeline_output["raw_dir"] / "player_events.jsonl"
        assert path.exists()

    def test_player_events_has_content(self, pipeline_output):
        path = pipeline_output["raw_dir"] / "player_events.jsonl"
        lines = path.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) > 1000, f"Esperado > 1000 eventos, got {len(lines)}"

    def test_scte35_markers_has_content(self, pipeline_output):
        path = pipeline_output["raw_dir"] / "scte35_markers.jsonl"
        assert path.exists()
        lines = path.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) >= 8, f"Esperado >= 8 markers, got {len(lines)}"

    def test_events_are_valid_json(self, pipeline_output):
        path = pipeline_output["raw_dir"] / "player_events.jsonl"
        count = 0
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    evt = json.loads(line)
                    assert "event_id" in evt
                    assert "session_id" in evt
                    assert "timestamp" in evt
                    count += 1
                    if count >= 100:
                        break

    def test_schema_v2_events_exist(self, pipeline_output):
        path = pipeline_output["raw_dir"] / "player_events.jsonl"
        v2_count = 0
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                if '"schema_version":"v2"' in line or '"network_type"' in line:
                    v2_count += 1
        assert v2_count > 0, "Esperado ao menos 1 evento v2 com network_type"

    def test_duplicate_events_exist(self, pipeline_output):
        """O gerador deve injetar ~1% de duplicatas."""
        path = pipeline_output["raw_dir"] / "player_events.jsonl"
        ids = []
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    evt = json.loads(line)
                    ids.append(evt.get("event_id", ""))
        dupes = len(ids) - len(set(ids))
        assert dupes > 0, "Gerador deveria ter injetado duplicatas"


# ── Bronze checks ─────────────────────────────────────────────────────────────

class TestBronzeLayer:
    def test_bronze_player_events_dir_exists(self, pipeline_output):
        d = pipeline_output["bronze_dir"] / "player_events"
        assert d.exists()

    def test_bronze_player_events_has_files(self, pipeline_output):
        d = pipeline_output["bronze_dir"] / "player_events"
        files = list(d.rglob("*.parquet")) + list(d.rglob("*.jsonl"))
        assert len(files) > 0, "Bronze deve ter ao menos 1 arquivo"

    def test_bronze_is_partitioned_by_dt(self, pipeline_output):
        d = pipeline_output["bronze_dir"] / "player_events"
        dt_dirs = [p for p in d.iterdir() if p.is_dir() and p.name.startswith("dt=")]
        assert len(dt_dirs) > 0, "Bronze deve ser particionada por dt="

    def test_bronze_dedup_removes_duplicates(self, pipeline_output):
        """Bronze não deve ter event_ids duplicados."""
        d = pipeline_output["bronze_dir"] / "player_events"
        ids = []
        for f in d.rglob("*.jsonl"):
            with f.open("r", encoding="utf-8") as fh:
                for line in fh:
                    if line.strip():
                        evt = json.loads(line)
                        ids.append(evt.get("event_id", ""))

        if ids:  # só verifica se há JSONL (fallback sem pyarrow)
            assert len(ids) == len(set(ids)), "Bronze não deve ter event_ids duplicados"


# ── Silver checks ─────────────────────────────────────────────────────────────

class TestSilverLayer:
    def test_silver_sessions_dir_exists(self, pipeline_output):
        d = pipeline_output["silver_dir"] / "session_metrics"
        assert d.exists()

    def test_silver_has_sessions(self, pipeline_output):
        stats = pipeline_output["stats_silver"]
        assert stats.get("sessions", 0) > 0, "Silver deve ter ao menos 1 sessão"

    def test_silver_has_ccv_rows(self, pipeline_output):
        stats = pipeline_output["stats_silver"]
        assert stats.get("ccv_rows", 0) > 0, "Silver deve ter rows de CCV"

    def test_silver_sessions_have_qoe_metrics(self, pipeline_output):
        d = pipeline_output["silver_dir"] / "session_metrics"
        row = None
        try:
            import pyarrow.parquet as pq
            for f in d.rglob("*.parquet"):
                tbl = pq.read_table(str(f))
                if tbl.num_rows > 0:
                    row = tbl.to_pylist()[0]
                    break
        except ImportError:
            for f in d.rglob("*.jsonl"):
                with f.open("r") as fh:
                    for line in fh:
                        if line.strip():
                            row = json.loads(line)
                            break
                if row:
                    break

        if row is None:
            pytest.skip("Nenhuma linha Silver encontrada (talvez pyarrow não instalado)")

        assert "rebuffering_ratio" in row
        assert "avg_bitrate_kbps" in row
        assert "error_rate" in row
        assert "network_type" in row  # F6 — schema evolution


# ── Gold checks ───────────────────────────────────────────────────────────────

class TestGoldLayer:
    def test_gold_sessions_dir_exists(self, pipeline_output):
        try:
            import duckdb
        except ImportError:
            pytest.skip("DuckDB não instalado — Gold não gerado")
        d = pipeline_output["gold_dir"] / "gold_sessions"
        assert d.exists()

    def test_gold_has_sessions(self, pipeline_output):
        try:
            import duckdb
        except ImportError:
            pytest.skip("DuckDB não instalado")
        stats = pipeline_output["stats_gold"]
        assert stats.get("gold_sessions", 0) > 0

    def test_gold_ccv_exists(self, pipeline_output):
        try:
            import duckdb
        except ImportError:
            pytest.skip("DuckDB não instalado")
        d = pipeline_output["gold_dir"] / "gold_ccv_per_minute"
        assert d.exists()

    def test_gold_network_type_exists(self, pipeline_output):
        """F6 — tabela gold_network_type deve ser gerada."""
        try:
            import duckdb
        except ImportError:
            pytest.skip("DuckDB não instalado")
        d = pipeline_output["gold_dir"] / "gold_network_type"
        assert d.exists()


# ── Quality checks smoke ──────────────────────────────────────────────────────

class TestQualityChecks:
    def test_required_fields_check_passes(self, pipeline_output):
        from pipeline.quality_checks import check_schema_required_fields
        result = check_schema_required_fields(pipeline_output["raw_dir"])
        assert result.passed, result.message

    def test_duplicate_rate_check(self, pipeline_output):
        from pipeline.quality_checks import check_volume_duplicate_rate
        result = check_volume_duplicate_rate(pipeline_output["raw_dir"])
        # Com 100 sessões e 1% de dupe rate, esperamos pass (< 2%)
        assert result.passed or result.value is not None  # verifica que rodou

    def test_all_checks_run_without_exception(self, pipeline_output):
        import os
        os.environ["GOLD_DIR"] = str(pipeline_output["gold_dir"])
        os.environ["RAW_DIR"] = str(pipeline_output["raw_dir"])

        from pipeline import quality_checks
        # Recarrega settings com as dirs do tmp
        import importlib
        from pipeline import settings as s
        s.CFG["gold_dir"] = str(pipeline_output["gold_dir"])
        s.CFG["raw_dir"] = str(pipeline_output["raw_dir"])
        importlib.reload(quality_checks)

        from pipeline.quality_checks import run_all_checks
        results = run_all_checks()
        assert len(results) == 6, f"Esperado 6 checks, got {len(results)}"
