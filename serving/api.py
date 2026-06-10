"""api.py — FastAPI serving layer.

Endpoints:
  GET /health              — liveness check
  GET /ccv                 — CCV por região (Silver ou Gold)
  GET /qoe                 — QoE rolling 5min por CDN (rebuffering ratio)
  GET /alerts              — alertas ativos (cdn-b degradada, schema drift)
  GET /commercial          — impacto comercial por marker SCTE-35
  GET /network-type        — distribuição network_type (F6 schema evolution)
  GET /quality-report      — último relatório de data quality
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

log = logging.getLogger("api")

app = FastAPI(
    title="Operação Maracanã — Analytics API",
    description="Near real-time e batch analytics para a final do Brasileirão 2026",
    version="1.0.0",
)

try:
    import duckdb
    _HAS_DUCKDB = True
except ImportError:
    _HAS_DUCKDB = False

try:
    import pyarrow.parquet as pq
    _HAS_ARROW = True
except ImportError:
    _HAS_ARROW = False

try:
    import pandas as pd
    _HAS_PANDAS = True
except ImportError:
    _HAS_PANDAS = False

# Lazy-resolve data dirs from settings
from pipeline.settings import CFG

_GOLD_DIR = Path(CFG["gold_dir"])
_SILVER_DIR = Path(CFG["silver_dir"])
_GOLD_QUALITY_DIR = _GOLD_DIR / "_quality_reports"


def _read_parquet_dir(directory: Path) -> list[dict]:
    if not directory.exists():
        return []
    records = []
    if _HAS_ARROW:
        for f in sorted(directory.rglob("*.parquet")):
            try:
                tbl = pq.read_table(str(f))
                records.extend(tbl.to_pylist())
            except Exception as e:
                log.warning(f"Erro lendo {f}: {e}")
    elif _HAS_PANDAS:
        import pandas as pd
        for f in sorted(directory.rglob("*.csv")):
            try:
                records.extend(pd.read_csv(f).to_dict("records"))
            except Exception:
                pass
    return records


def _read_silver_jsonl(directory: Path) -> list[dict]:
    records = []
    for f in sorted(directory.rglob("*.jsonl")):
        with f.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    try:
                        records.append(json.loads(line))
                    except Exception:
                        pass
    return records


def _get_ccv_data() -> list[dict]:
    """Tenta Gold primeiro, depois Silver."""
    gold = _read_parquet_dir(_GOLD_DIR / "gold_ccv_per_minute")
    if gold:
        return gold
    # Fallback Silver
    silver = _read_parquet_dir(_SILVER_DIR / "ccv_by_window")
    if silver:
        return silver
    return _read_silver_jsonl(_SILVER_DIR / "ccv_by_window")


def _get_sessions_data() -> list[dict]:
    data = _read_parquet_dir(_GOLD_DIR / "gold_sessions")
    if not data:
        data = _read_parquet_dir(_SILVER_DIR / "session_metrics")
    return data


def _serialize(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    return str(obj)


@app.get("/health")
def health():
    return {"status": "ok", "timestamp": datetime.now(tz=timezone.utc).isoformat()}


@app.get("/ccv")
def get_ccv(region: str | None = None, cdn: str | None = None):
    """CCV (Concurrent Viewers) por região, agrupado por minuto."""
    data = _get_ccv_data()
    if not data:
        raise HTTPException(status_code=404, detail="Dados de CCV não encontrados. Rode 'make pipeline' primeiro.")

    if region:
        data = [r for r in data if r.get("region") == region]
    if cdn:
        data = [r for r in data if r.get("cdn") == cdn]

    # Agrega por region
    from collections import defaultdict
    by_region: dict[str, int] = defaultdict(int)
    by_cdn: dict[str, int] = defaultdict(int)
    total = 0
    for row in data:
        ccv = int(row.get("ccv", 0))
        r = str(row.get("region", ""))
        c = str(row.get("cdn", ""))
        by_region[r] += ccv
        by_cdn[c] += ccv
        total += ccv

    return JSONResponse(content={
        "total_ccv": total,
        "by_region": dict(sorted(by_region.items(), key=lambda x: -x[1])),
        "by_cdn": dict(sorted(by_cdn.items(), key=lambda x: -x[1])),
        "rows": len(data),
        "source": "gold" if _read_parquet_dir(_GOLD_DIR / "gold_ccv_per_minute") else "silver",
    })


@app.get("/qoe")
def get_qoe(cdn: str | None = None, window_minutes: int = 5):
    """QoE rolling por CDN: rebuffering ratio, avg bitrate, error rate."""
    sessions = _get_sessions_data()
    if not sessions:
        raise HTTPException(status_code=404, detail="Dados de sessão não encontrados. Rode 'make pipeline' primeiro.")

    if cdn:
        sessions = [s for s in sessions if s.get("cdn") == cdn]

    from collections import defaultdict
    metrics: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(list))

    for s in sessions:
        c = str(s.get("cdn", "unknown"))
        rb = s.get("rebuffering_ratio")
        br = s.get("avg_bitrate_kbps")
        er = s.get("error_rate")
        if rb is not None:
            metrics[c]["rebuffering_ratio"].append(float(rb))
        if br is not None:
            metrics[c]["avg_bitrate_kbps"].append(float(br))
        if er is not None:
            metrics[c]["error_rate"].append(float(er))

    result = {}
    for c, vals in metrics.items():
        def avg(lst): return round(sum(lst) / len(lst), 4) if lst else None
        result[c] = {
            "rebuffering_ratio_avg": avg(vals["rebuffering_ratio"]),
            "avg_bitrate_kbps": avg(vals["avg_bitrate_kbps"]),
            "error_rate_avg": avg(vals["error_rate"]),
            "session_count": len(vals["rebuffering_ratio"]),
        }

    return JSONResponse(content={"qoe_by_cdn": result, "window_minutes": window_minutes})


@app.get("/alerts")
def get_alerts():
    """Alertas ativos: cdn-b degradação, schema drift."""
    alerts = []
    sessions = _get_sessions_data()

    # Alert 1: cdn-b error rate
    cdn_b = [s for s in sessions if s.get("cdn") == "cdn-b"]
    if cdn_b:
        error_rates = [float(s.get("error_rate", 0)) for s in cdn_b if s.get("error_rate") is not None]
        avg_er = sum(error_rates) / len(error_rates) if error_rates else 0
        if avg_er > 0.05:
            alerts.append({
                "id": "CDN_B_DEGRADED",
                "severity": "HIGH" if avg_er > 0.10 else "MEDIUM",
                "message": f"cdn-b error rate = {avg_er:.2%} (SLO: < 5%)",
                "cdn": "cdn-b",
                "current_value": avg_er,
                "threshold": 0.05,
            })

        rb_rates = [float(s.get("rebuffering_ratio", 0)) for s in cdn_b if s.get("rebuffering_ratio") is not None]
        avg_rb = sum(rb_rates) / len(rb_rates) if rb_rates else 0
        if avg_rb > 0.10:
            alerts.append({
                "id": "CDN_B_HIGH_REBUFFERING",
                "severity": "HIGH",
                "message": f"cdn-b rebuffering ratio = {avg_rb:.2%} (SLO: < 10%)",
                "cdn": "cdn-b",
                "current_value": avg_rb,
                "threshold": 0.10,
            })

    # Alert 2: Schema drift — verifica se temos eventos v2 nos dados
    raw_dir = Path(CFG["raw_dir"])
    v2_count = 0
    raw_path = raw_dir / "player_events.jsonl"
    if raw_path.exists():
        with raw_path.open("r") as f:
            for line in f:
                try:
                    evt = json.loads(line)
                    if evt.get("schema_version") == "v2":
                        v2_count += 1
                except Exception:
                    pass
    if v2_count > 0:
        alerts.append({
            "id": "SCHEMA_V2_DETECTED",
            "severity": "INFO",
            "message": f"{v2_count:,} eventos schema v2 detectados com campo network_type",
            "action": "Verificar compatibilidade BACKWARD — consumers antigos devem ignorar network_type",
        })

    return JSONResponse(content={
        "alerts": alerts,
        "alert_count": len(alerts),
        "evaluated_at": datetime.now(tz=timezone.utc).isoformat(),
    })


@app.get("/commercial")
def get_commercial_impact():
    """Impacto comercial por marker SCTE-35: impressões e receita."""
    data = _read_parquet_dir(_GOLD_DIR / "gold_ad_impact")
    if not data:
        raise HTTPException(status_code=404, detail="Dados de impacto comercial não encontrados. Rode 'make gold'.")

    # Ordena por revenue descendente
    data = sorted(data, key=lambda r: float(r.get("total_revenue_cpm_brl", 0) or 0), reverse=True)

    total_revenue = sum(float(r.get("total_revenue_cpm_brl", 0) or 0) for r in data)
    total_impressions = sum(int(r.get("total_impressions", 0) or 0) for r in data)

    return JSONResponse(content={
        "total_revenue_cpm_brl": round(total_revenue, 2),
        "total_impressions": total_impressions,
        "by_marker": [
            {k: _serialize(v) for k, v in row.items()}
            for row in data
        ],
    })


@app.get("/network-type")
def get_network_type():
    """Distribuição de network_type (F6 — schema evolution)."""
    data = _read_parquet_dir(_GOLD_DIR / "gold_network_type")
    if not data:
        # Fallback: lê diretamente dos dados raw
        raw_path = Path(CFG["raw_dir"]) / "player_events.jsonl"
        nt_counts: dict[str, int] = {}
        if raw_path.exists():
            with raw_path.open("r") as f:
                for line in f:
                    try:
                        evt = json.loads(line)
                        nt = evt.get("network_type") or "unknown"
                        nt_counts[nt] = nt_counts.get(nt, 0) + 1
                    except Exception:
                        pass
        return JSONResponse(content={"network_type_distribution": nt_counts, "source": "raw"})

    from collections import defaultdict
    by_nt: dict[str, int] = defaultdict(int)
    for row in data:
        nt = str(row.get("network_type", "unknown"))
        by_nt[nt] += int(row.get("event_count", 0))

    return JSONResponse(content={"network_type_distribution": dict(by_nt), "source": "gold"})


@app.get("/quality-report")
def get_quality_report():
    """Último relatório de data quality."""
    if not _GOLD_QUALITY_DIR.exists():
        raise HTTPException(status_code=404, detail="Nenhum relatório encontrado. Rode 'make quality'.")

    reports = sorted(_GOLD_QUALITY_DIR.glob("*.json"), reverse=True)
    if not reports:
        raise HTTPException(status_code=404, detail="Nenhum relatório encontrado.")

    latest = reports[0]
    with latest.open("r", encoding="utf-8") as f:
        report = json.load(f)

    return JSONResponse(content={
        "report_file": latest.name,
        "checks": report,
        "summary": {
            "total": len(report),
            "passed": sum(1 for c in report if c.get("passed")),
            "failed": sum(1 for c in report if not c.get("passed")),
        },
    })
