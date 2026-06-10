"""settings.py — carrega configuração de config.yaml + variáveis de ambiente."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

try:
    import yaml
    def _load_yaml(path: Path) -> dict:
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}
except ImportError:
    import json
    def _load_yaml(path: Path) -> dict:
        return json.loads(path.read_text(encoding="utf-8")) if path.suffix == ".json" else {}

_ROOT = Path(__file__).parent.parent

DEFAULTS: dict[str, Any] = {
    "kafka_bootstrap_servers": "localhost:19092",
    "bronze_dir": "data/bronze",
    "silver_dir": "data/silver",
    "gold_dir": "data/gold",
    "raw_dir": "data/raw",
    "silver_flush_interval_s": 30,
    "silver_window_size_s": 60,
    "silver_allowed_lateness_s": 15,
    "simulation_mode": True,
}


def load() -> dict[str, Any]:
    cfg: dict[str, Any] = dict(DEFAULTS)
    yaml_path = _ROOT / "config.yaml"
    if yaml_path.exists():
        cfg.update(_load_yaml(yaml_path))

    # Env overrides (uppercase key)
    env_map = {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka_bootstrap_servers",
        "BRONZE_DIR": "bronze_dir",
        "SILVER_DIR": "silver_dir",
        "GOLD_DIR": "gold_dir",
        "RAW_DIR": "raw_dir",
        "SIMULATION_MODE": "simulation_mode",
        "LOG_LEVEL": "log_level",
    }
    for env_key, cfg_key in env_map.items():
        val = os.environ.get(env_key)
        if val is not None:
            if val.lower() in ("true", "false"):
                cfg[cfg_key] = val.lower() == "true"
            else:
                cfg[cfg_key] = val

    # Resolve dirs relative to project root
    for key in ("bronze_dir", "silver_dir", "gold_dir", "raw_dir"):
        cfg[key] = str(_ROOT / cfg[key])

    return cfg


CFG = load()
