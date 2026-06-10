"""scte35_markers.py — Stream B: marcadores SCTE-35."""
from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path
from typing import Any

from .common import make_rng, parse_iso, to_iso_ms, uuid_from_rng

CHANNEL = "live-brasileirao-final-2026"

SCTE35_SCHEDULE: list[tuple[float, str, int, str]] = [
    (5.0,  "commercial",       60,  "splice_insert"),
    (12.0, "program_boundary", 0,   "time_signal"),
    (30.0, "commercial",       45,  "splice_insert"),
    (45.0, "commercial",       60,  "splice_insert"),
    (60.0, "program_boundary", 0,   "time_signal"),
    (60.5, "commercial",       900, "splice_insert"),
    (75.0, "program_boundary", 0,   "time_signal"),
    (88.0, "commercial",       45,  "splice_insert"),
    (92.5, "blackout",         180, "splice_insert"),
    (100.0, "commercial",      60,  "splice_insert"),
]


def generate(cfg: dict[str, Any]) -> Path:
    rng = make_rng(cfg["seed"], salt="scte35")
    event_start = parse_iso(cfg["event_start_utc"])
    duration_s_total = cfg["event_duration_minutes"] * 60
    output_dir = Path(cfg["output_dir"])
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "scte35_markers.jsonl"
    markers = []
    event_id_counter = 1000
    pts_base = rng.randint(100_000_000, 900_000_000)
    for rel_min, break_type, duration_s, splice_cmd in SCTE35_SCHEDULE:
        jitter_s = rng.uniform(-2.0, 2.0)
        offset_s = rel_min * 60 + jitter_s
        if offset_s < 0 or offset_s > duration_s_total:
            continue
        wallclock = event_start + timedelta(seconds=offset_s)
        pts_time = pts_base + int(offset_s * 90_000)
        out_of_network = break_type in ("commercial", "blackout")
        markers.append({
            "marker_id": uuid_from_rng(rng),
            "channel": CHANNEL,
            "splice_command": splice_cmd,
            "event_id_scte": event_id_counter,
            "out_of_network": out_of_network,
            "pts_time": pts_time,
            "wallclock": to_iso_ms(wallclock),
            "duration_s": duration_s,
            "break_type": break_type,
        })
        event_id_counter += 1
    print(f"[scte35] gerados {len(markers)} marcadores; escrevendo em {output_path}")
    with output_path.open("w", encoding="utf-8") as f:
        for m in markers:
            f.write(json.dumps(m, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")
    return output_path
