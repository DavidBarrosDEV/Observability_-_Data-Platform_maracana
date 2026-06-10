"""ad_decisions.py — Dataset D (bônus): respostas do ad server por impressão."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .common import make_rng, to_iso_ms, uuid_from_rng

ADVERTISERS = [
    ("adv-001", "Cervejaria Brahma"), ("adv-002", "Banco Itaú"),
    ("adv-003", "Vivo Telecom"), ("adv-004", "Magalu"),
    ("adv-005", "Volkswagen"), ("adv-006", "Coca-Cola"),
    ("adv-007", "Nubank"), ("adv-008", "Mercado Livre"),
    ("adv-009", "iFood"), ("adv-010", "Casas Bahia"),
    ("adv-011", "Bradesco"), ("adv-012", "Stellantis (Fiat)"),
    ("adv-013", "Amstel"), ("adv-014", "TIM Brasil"), ("adv-015", "Heineken"),
]
CREATIVE_DURATIONS = [15, 30, 60]


def _build_creative_pool(rng):
    pool = []
    for adv_id, adv_name in ADVERTISERS:
        n_creatives = rng.randint(1, 3)
        for _ in range(n_creatives):
            dur = rng.choice(CREATIVE_DURATIONS)
            base_cpm = rng.uniform(35.0, 120.0)
            pool.append({
                "creative_id": uuid_from_rng(rng),
                "advertiser_id": adv_id,
                "advertiser_name": adv_name,
                "duration_s": dur,
                "base_cpm_brl": round(base_cpm, 2),
            })
    return pool


def _generate_decisions_for_marker(rng, marker, creative_pool, n_sessions, cfg):
    if marker["break_type"] != "commercial":
        return []
    active_ratio = 0.65 if 60 <= marker["event_id_scte"] - 1000 < 90 else 0.45
    n_active = int(n_sessions * active_ratio)
    n_impressioned = int(n_active * rng.uniform(0.55, 0.75))
    duration = marker["duration_s"]
    if duration >= 600:
        n_slots = rng.randint(10, 18)
    elif duration >= 60:
        n_slots = rng.randint(2, 4)
    else:
        n_slots = rng.randint(1, 2)
    marker_start = marker["wallclock"]
    decisions = []
    for _ in range(n_impressioned):
        picked = rng.sample(creative_pool, k=min(n_slots, len(creative_pool)))
        for slot_idx, creative in enumerate(picked):
            final_cpm = creative["base_cpm_brl"] * rng.uniform(0.85, 1.20)
            decisions.append({
                "decision_id": uuid_from_rng(rng),
                "marker_id": marker["marker_id"],
                "event_id_scte": marker["event_id_scte"],
                "channel": marker["channel"],
                "user_id_anon": "u-" + uuid_from_rng(rng)[:12],
                "slot_index": slot_idx,
                "creative_id": creative["creative_id"],
                "creative_duration_s": creative["duration_s"],
                "advertiser_id": creative["advertiser_id"],
                "advertiser_name": creative["advertiser_name"],
                "price_cpm_brl": round(final_cpm, 2),
                "served_ts": marker_start,
                "ssai_provider": "adserver-internal",
            })
    return decisions


def generate(cfg: dict[str, Any]) -> Path:
    rng = make_rng(cfg["seed"], salt="ad_decisions")
    output_dir = Path(cfg["output_dir"])
    output_dir.mkdir(parents=True, exist_ok=True)
    markers_path = output_dir / "scte35_markers.jsonl"
    if not markers_path.exists():
        raise FileNotFoundError(f"{markers_path} não encontrado. Rode o gerador de SCTE-35 primeiro.")
    markers = []
    with markers_path.open("r", encoding="utf-8") as f:
        for line in f:
            markers.append(json.loads(line))
    creative_pool = _build_creative_pool(rng)
    print(f"[ad_decisions] pool de {len(creative_pool)} criativos; processando {len(markers)} markers")
    all_decisions = []
    for marker in markers:
        all_decisions.extend(_generate_decisions_for_marker(rng, marker, creative_pool, cfg["n_sessions"], cfg))
    output_path = output_dir / "ad_decisions.jsonl"
    print(f"[ad_decisions] gerados {len(all_decisions)} decisões; escrevendo em {output_path}")
    with output_path.open("w", encoding="utf-8") as f:
        for d in all_decisions:
            f.write(json.dumps(d, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")
    return output_path
