"""producer.py — lê JSONL e publica nos tópicos Kafka/Redpanda.

Modos de operação:
  --mode kafka   : publica via kafka-python (requer broker rodando)
  --mode file    : simula publicação — apenas valida schemas e conta mensagens
                   (usado por make pipeline em modo local sem Docker)
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path
from typing import Any

from pipeline.schemas import validate
from pipeline.settings import CFG

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("producer")

STREAM_FILES = {
    "player-events":    "player_events.jsonl",
    "scte35-markers":   "scte35_markers.jsonl",
    "content-metadata": "content_metadata.jsonl",
    "ad-decisions":     "ad_decisions.jsonl",
}


def _make_kafka_producer():
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=CFG["kafka_bootstrap_servers"],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
        max_block_ms=30_000,
    )


def _publish_file(topic: str, jsonl_path: Path, producer=None, batch_size: int = 500) -> dict[str, int]:
    stats = {"total": 0, "invalid": 0, "published": 0}
    batch = []
    with jsonl_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as e:
                log.warning(f"[{topic}] JSON inválido: {e}")
                stats["invalid"] += 1
                continue

            stats["total"] += 1
            ok, msg = validate(record, topic)
            if not ok:
                log.debug(f"[{topic}] schema inválido: {msg}")
                stats["invalid"] += 1

            if producer is not None:
                batch.append(record)
                if len(batch) >= batch_size:
                    for r in batch:
                        producer.send(topic, value=r)
                    producer.flush()
                    batch = []
            stats["published"] += 1

    # flush remaining
    if producer is not None and batch:
        for r in batch:
            producer.send(topic, value=r)
        producer.flush()

    return stats


def run(mode: str = "file") -> None:
    raw_dir = Path(CFG["raw_dir"])
    if not raw_dir.exists():
        log.error(f"Diretório raw não encontrado: {raw_dir}. Rode 'make generate' primeiro.")
        sys.exit(1)

    producer = None
    if mode == "kafka":
        log.info(f"Conectando ao broker: {CFG['kafka_bootstrap_servers']}")
        try:
            producer = _make_kafka_producer()
            log.info("Produtor Kafka criado com sucesso")
        except Exception as e:
            log.error(f"Falha ao criar produtor Kafka: {e}. Fallback para modo file.")
            producer = None

    t0 = time.time()
    for topic, filename in STREAM_FILES.items():
        path = raw_dir / filename
        if not path.exists():
            log.warning(f"[{topic}] arquivo não encontrado: {path}")
            continue
        log.info(f"[{topic}] publicando {path} ...")
        stats = _publish_file(topic, path, producer=producer)
        log.info(
            f"[{topic}] total={stats['total']:,} "
            f"published={stats['published']:,} "
            f"invalid={stats['invalid']:,}"
        )

    if producer is not None:
        producer.close()

    elapsed = time.time() - t0
    log.info(f"Producer concluído em {elapsed:.1f}s")


def main() -> None:
    p = argparse.ArgumentParser(description="Publica datasets JSONL nos tópicos Kafka/Redpanda")
    p.add_argument("--mode", choices=["kafka", "file"], default="file",
                   help="'kafka' envia para broker; 'file' apenas valida schemas")
    args = p.parse_args()
    run(mode=args.mode)


if __name__ == "__main__":
    main()
