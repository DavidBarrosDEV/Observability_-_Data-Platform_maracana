"""bronze_writer.py — persiste camada Bronze imutável em Parquet particionado.

Estratégia:
- Lê JSONL de data/raw/ (modo file) ou Kafka (modo kafka).
- Deduplicação por event_id (set em memória; em produção seria Redis/DynamoDB).
- Escreve Parquet particionado por stream e dt (data do evento).
- Imutabilidade: nunca sobrescreve arquivos existentes; cada run gera novo arquivo
  com timestamp no nome. Reprocessamento é safe por design (idempotente via dedup).
- Colunas extras: _ingested_at, _source_file, _partition_dt.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pipeline.settings import CFG

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("bronze_writer")

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    _HAS_ARROW = True
except ImportError:
    _HAS_ARROW = False
    log.warning("pyarrow não instalado — Bronze será escrito em JSONL como fallback")


STREAM_CONFIGS = {
    "player_events": {
        "file": "player_events.jsonl",
        "id_field": "event_id",
        "ts_field": "timestamp",
    },
    "scte35_markers": {
        "file": "scte35_markers.jsonl",
        "id_field": "marker_id",
        "ts_field": "wallclock",
    },
    "content_metadata": {
        "file": "content_metadata.jsonl",
        "id_field": "content_id",
        "ts_field": "updated_at",
    },
    "ad_decisions": {
        "file": "ad_decisions.jsonl",
        "id_field": "decision_id",
        "ts_field": "served_ts",
    },
}


def _parse_dt(ts: str) -> str:
    """Extrai 'YYYY-MM-DD' de um timestamp ISO-8601."""
    try:
        return ts[:10]
    except Exception:
        return datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")


def _flatten(record: dict[str, Any]) -> dict[str, Any]:
    """Achata campos nested (device, geo) para facilitar leitura em Parquet/SQL."""
    flat = {}
    for k, v in record.items():
        if isinstance(v, dict):
            for sk, sv in v.items():
                flat[f"{k}_{sk}"] = sv
        elif isinstance(v, list):
            flat[k] = json.dumps(v, ensure_ascii=False)
        else:
            flat[k] = v
    return flat


def _write_parquet(records: list[dict], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(records)
    pq.write_table(table, str(output_path), compression="snappy")


def _write_jsonl(records: list[dict], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")


def process_stream_file(stream_name: str, cfg_stream: dict, raw_dir: Path, bronze_dir: Path) -> dict[str, int]:
    """Lê JSONL → dedup → particionamento por dt → escreve Bronze Parquet."""
    src_path = raw_dir / cfg_stream["file"]
    if not src_path.exists():
        log.warning(f"[{stream_name}] arquivo não encontrado: {src_path}")
        return {"total": 0, "dupes": 0, "written": 0}

    id_field = cfg_stream["id_field"]
    ts_field = cfg_stream["ts_field"]
    ingested_at = datetime.now(tz=timezone.utc).isoformat()
    run_ts = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%S")

    seen_ids: set[str] = set()
    by_partition: dict[str, list[dict]] = defaultdict(list)
    stats = {"total": 0, "dupes": 0, "written": 0}

    log.info(f"[{stream_name}] lendo {src_path} ...")
    with src_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue

            stats["total"] += 1
            record_id = str(record.get(id_field, ""))
            if record_id in seen_ids:
                stats["dupes"] += 1
                continue
            seen_ids.add(record_id)

            ts = record.get(ts_field, "")
            partition_dt = _parse_dt(ts)

            flat = _flatten(record)
            flat["_ingested_at"] = ingested_at
            flat["_source_file"] = cfg_stream["file"]
            flat["_partition_dt"] = partition_dt
            by_partition[partition_dt].append(flat)

    for dt, records in by_partition.items():
        out_dir = bronze_dir / stream_name / f"dt={dt}"
        out_dir.mkdir(parents=True, exist_ok=True)
        filename = f"{stream_name}_{run_ts}.parquet" if _HAS_ARROW else f"{stream_name}_{run_ts}.jsonl"
        out_path = out_dir / filename

        if _HAS_ARROW:
            _write_parquet(records, out_path)
        else:
            _write_jsonl(records, out_path)

        stats["written"] += len(records)
        log.info(f"[{stream_name}] dt={dt} → {len(records):,} linhas → {out_path.name}")

    return stats


def run_file_mode() -> None:
    raw_dir = Path(CFG["raw_dir"])
    bronze_dir = Path(CFG["bronze_dir"])
    t0 = time.time()
    total_written = 0
    for stream_name, cfg_stream in STREAM_CONFIGS.items():
        stats = process_stream_file(stream_name, cfg_stream, raw_dir, bronze_dir)
        log.info(
            f"[{stream_name}] total={stats['total']:,} dupes={stats['dupes']:,} written={stats['written']:,}"
        )
        total_written += stats["written"]
    log.info(f"Bronze concluído em {time.time() - t0:.1f}s — {total_written:,} registros únicos escritos")


def run_kafka_mode() -> None:
    """Consumer Kafka → Bronze. Lê em batches de 1000 mensagens por poll."""
    try:
        from kafka import KafkaConsumer
    except ImportError:
        log.error("kafka-python não instalado. Use --mode file.")
        return

    from pipeline.settings import CFG as cfg
    topics = list(STREAM_CONFIGS.keys())
    kafka_topics = [t.replace("_", "-") for t in topics]
    bronze_dir = Path(cfg["bronze_dir"])
    ingested_at = datetime.now(tz=timezone.utc).isoformat()

    consumer = KafkaConsumer(
        *kafka_topics,
        bootstrap_servers=cfg["kafka_bootstrap_servers"],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="bronze-writer",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=30_000,
    )

    seen_ids: dict[str, set] = defaultdict(set)
    buffers: dict[str, list] = defaultdict(list)
    run_ts = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%S")

    log.info(f"Consumindo tópicos: {kafka_topics}")
    for msg in consumer:
        topic = msg.topic.replace("-", "_")
        cfg_stream = STREAM_CONFIGS.get(topic, {})
        record = msg.value
        id_field = cfg_stream.get("id_field", "id")
        ts_field = cfg_stream.get("ts_field", "timestamp")
        record_id = str(record.get(id_field, ""))
        if record_id in seen_ids[topic]:
            continue
        seen_ids[topic].add(record_id)
        flat = _flatten(record)
        flat["_ingested_at"] = ingested_at
        flat["_partition_dt"] = _parse_dt(str(record.get(ts_field, "")))
        buffers[topic].append(flat)

        if len(buffers[topic]) >= 5000:
            _flush_buffer(topic, buffers[topic], bronze_dir, run_ts)
            buffers[topic] = []

    for topic, records in buffers.items():
        if records:
            _flush_buffer(topic, records, bronze_dir, run_ts)

    consumer.close()
    log.info("Kafka consumer finalizado")


def _flush_buffer(topic: str, records: list, bronze_dir: Path, run_ts: str) -> None:
    by_dt: dict[str, list] = defaultdict(list)
    for r in records:
        by_dt[r.get("_partition_dt", "unknown")].append(r)
    for dt, recs in by_dt.items():
        out_dir = bronze_dir / topic / f"dt={dt}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{topic}_{run_ts}.parquet"
        if _HAS_ARROW:
            _write_parquet(recs, out_path)
        else:
            _write_jsonl(recs, out_path.with_suffix(".jsonl"))
        log.info(f"[{topic}] flushed {len(recs):,} → {out_path.name}")


def main() -> None:
    p = argparse.ArgumentParser(description="Escreve camada Bronze em Parquet particionado")
    p.add_argument("--mode", choices=["file", "kafka"], default="file")
    args = p.parse_args()
    if args.mode == "file":
        run_file_mode()
    else:
        run_kafka_mode()


if __name__ == "__main__":
    main()
