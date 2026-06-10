"""
common.py — utilidades compartilhadas entre os geradores.
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DEFAULT_CONFIG: dict[str, Any] = {
    "event_start_utc": "2026-05-20T21:45:00Z",
    "event_duration_minutes": 105,
    "n_sessions": 2000,
    "peak_concurrency_ratio": 0.65,
    "seed": 42,
    "cdn_b_degradation_window_min": [60, 75],
    "out_of_order_max_seconds": 15,
    "duplicate_rate": 0.01,
    "schema_v2_rate": 0.005,
    "device_clock_skew_seconds": 5,
    "output_dir": "data/raw",
}


def load_config(path: str | os.PathLike | None = None) -> dict[str, Any]:
    cfg = DEFAULT_CONFIG.copy()
    if path is None:
        return cfg
    p = Path(path)
    if not p.exists():
        return cfg
    try:
        import yaml  # type: ignore
    except ImportError:
        if p.suffix.lower() == ".json":
            cfg.update(json.loads(p.read_text(encoding="utf-8")))
        return cfg
    cfg.update(yaml.safe_load(p.read_text(encoding="utf-8")) or {})
    return cfg


def make_rng(seed: int, salt: str = "") -> random.Random:
    h = hashlib.sha256(f"{seed}:{salt}".encode()).digest()
    return random.Random(int.from_bytes(h[:8], "big"))


DEVICE_POPULATION: list[tuple[float, str, str, str]] = [
    (0.18, "smart_tv", "LG-OLED-2024", "webOS"),
    (0.12, "smart_tv", "Samsung-QLED-2023", "Tizen"),
    (0.10, "smart_tv", "TCL-Roku-2024", "RokuOS"),
    (0.20, "mobile", "iPhone-15", "iOS"),
    (0.15, "mobile", "Samsung-Galaxy-S24", "Android"),
    (0.05, "mobile", "Motorola-G84", "Android"),
    (0.08, "web", "Chrome-Desktop", "Windows"),
    (0.04, "web", "Safari-Desktop", "macOS"),
    (0.03, "tablet", "iPad-Air", "iPadOS"),
    (0.03, "ctv", "Chromecast-4K", "AndroidTV"),
    (0.02, "ctv", "AppleTV-4K", "tvOS"),
]

APP_VERSIONS = ["1.40.2", "1.41.0", "1.41.3", "1.42.0", "1.42.1"]

GEO_POPULATION: list[tuple[float, str, str, list[str]]] = [
    (0.22, "SE", "SP", ["São Paulo", "Campinas", "Santos", "Sorocaba"]),
    (0.15, "SE", "RJ", ["Rio de Janeiro", "Niterói", "Petrópolis"]),
    (0.06, "SE", "MG", ["Belo Horizonte", "Uberlândia"]),
    (0.03, "SE", "ES", ["Vitória", "Vila Velha"]),
    (0.05, "S", "RS", ["Porto Alegre", "Caxias do Sul"]),
    (0.04, "S", "PR", ["Curitiba", "Londrina"]),
    (0.03, "S", "SC", ["Florianópolis", "Joinville"]),
    (0.06, "NE", "BA", ["Salvador", "Feira de Santana"]),
    (0.04, "NE", "PE", ["Recife", "Olinda"]),
    (0.04, "NE", "CE", ["Fortaleza"]),
    (0.04, "NE", "MA", ["São Luís"]),
    (0.03, "NE", "PB", ["João Pessoa"]),
    (0.03, "NE", "RN", ["Natal"]),
    (0.04, "CO", "DF", ["Brasília"]),
    (0.03, "CO", "GO", ["Goiânia"]),
    (0.03, "CO", "MT", ["Cuiabá"]),
    (0.03, "N", "PA", ["Belém"]),
    (0.02, "N", "AM", ["Manaus"]),
    (0.02, "N", "RO", ["Porto Velho"]),
    (0.01, "N", "TO", ["Palmas"]),
]

CDN_POPULATION: list[tuple[float, str]] = [
    (0.50, "cdn-a"),
    (0.30, "cdn-b"),
    (0.20, "cdn-c"),
]

ISP_POPULATION: list[tuple[float, str]] = [
    (0.22, "isp-vivo"),
    (0.18, "isp-claro"),
    (0.15, "isp-tim"),
    (0.10, "isp-oi"),
    (0.08, "isp-algar"),
    (0.07, "isp-sumicity"),
    (0.20, "isp-outros"),
]

BITRATE_LADDER_KBPS: list[tuple[float, int]] = [
    (0.05, 400),
    (0.08, 1200),
    (0.20, 2500),
    (0.30, 4500),
    (0.27, 5800),
    (0.10, 8000),
]

ERROR_CODES: list[tuple[float, str]] = [
    (0.35, "NETWORK_TIMEOUT"),
    (0.20, "MANIFEST_DOWNLOAD_FAIL"),
    (0.15, "SEGMENT_DOWNLOAD_FAIL"),
    (0.10, "DRM_LICENSE_FAIL"),
    (0.10, "DECODER_INIT_FAIL"),
    (0.05, "ADS_FAIL"),
    (0.05, "UNKNOWN"),
]


def weighted_choice(rng: random.Random, population: list[tuple[float, Any]]) -> Any:
    weights = [w for w, _ in population]
    items = [it for _, it in population]
    return rng.choices(items, weights=weights, k=1)[0]


def weighted_choice_tuple(rng: random.Random, population: list[tuple]) -> tuple:
    weights = [t[0] for t in population]
    return rng.choices(population, weights=weights, k=1)[0]


def parse_iso(s: str) -> datetime:
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def to_iso_ms(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    s = dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")
    return s.replace("+00:00", "Z")


def stable_user_hash(seed: int, session_idx: int) -> str:
    h = hashlib.sha256(f"user:{seed}:{session_idx // 3}".encode()).hexdigest()
    return h[:16]


def uuid_from_rng(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


@dataclass
class ArrivalCurve:
    duration_min: int
    peak_min: int = 60
    halftime_min: int = 50
    rng: random.Random = field(default_factory=lambda: random.Random())

    def arrival_time_offset_sec(self) -> int:
        roll = self.rng.random()
        if roll < 0.10:
            mu, sigma = 5, 4
        elif roll < 0.30:
            mu, sigma = 25, 8
        elif roll < 0.45:
            mu, sigma = self.halftime_min, 3
        else:
            mu, sigma = self.peak_min, 12
        t = self.rng.gauss(mu, sigma)
        t = max(0.0, min(float(self.duration_min - 1), t))
        return int(t * 60)
