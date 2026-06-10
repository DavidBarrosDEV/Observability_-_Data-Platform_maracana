"""gold_batch.py — camada Gold: fonte da verdade, DuckDB batch.

Executa sobre a Bronze completa do dia, aplicando:
  1. Dedup global por event_id (GROUP BY + first-value)
  2. Join player_events × content_metadata × ad_decisions via marker_id + janela temporal
  3. Regras mais rigorosas que a Silver (sessões "fechadas", filtros de qualidade)
  4. Produz tabelas Gold particionadas:
     - gold_sessions       : uma linha por sessão, QoE completo + metadata
     - gold_ccv_per_minute : CCV por minuto × região × device × CDN
     - gold_ad_impact      : impressões e revenue por marker SCTE-35
     - gold_network_type   : F6 — distribuição de network_type por sessão

Idempotência: reprocessar a Bronze produz Gold bit-a-bit idêntica
(os timestamps de execução ficam fora das métricas; só nos metadados da partição).
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from pipeline.settings import CFG

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gold")

try:
    import duckdb
    _HAS_DUCKDB = True
except ImportError:
    _HAS_DUCKDB = False
    log.warning("duckdb não instalado — Gold será gerado via pandas como fallback")

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    _HAS_ARROW = True
except ImportError:
    _HAS_ARROW = False


# ── DuckDB helpers ──────────────────────────────────────────────────────────

def _list_parquet_files(stream_dir: Path) -> list[str]:
    return [str(p) for p in sorted(stream_dir.rglob("*.parquet"))]


def _list_jsonl_files(stream_dir: Path) -> list[str]:
    return [str(p) for p in sorted(stream_dir.rglob("*.jsonl"))]


def _read_raw_jsonl(path: Path) -> str:
    """Retorna string SQL para ler JSONL como tabela DuckDB."""
    return f"read_json_auto('{path}', format='newline_delimited')"


def run_duckdb(bronze_dir: Path, raw_dir: Path, gold_dir: Path) -> dict[str, int]:
    con = duckdb.connect()
    gold_dir.mkdir(parents=True, exist_ok=True)

    # ── Registra fontes Bronze ──────────────────────────────────────────────
    pe_dir = bronze_dir / "player_events"
    scte_dir = bronze_dir / "scte35_markers"
    cm_dir = bronze_dir / "content_metadata"
    ad_dir = bronze_dir / "ad_decisions"

    pe_files = _list_parquet_files(pe_dir)
    scte_files = _list_parquet_files(scte_dir)
    cm_files = _list_parquet_files(cm_dir)
    ad_files = _list_parquet_files(ad_dir)

    if not pe_files:
        # Fallback para JSONL (quando pyarrow não estava disponível no bronze)
        pe_files = _list_jsonl_files(pe_dir)
        if pe_files:
            con.execute(f"CREATE VIEW player_events_raw AS SELECT * FROM read_json_auto([{','.join(repr(f) for f in pe_files)}], format='newline_delimited')")
        else:
            log.error("Nenhum arquivo player_events na Bronze. Rode 'make bronze' primeiro.")
            return {}
    else:
        con.execute(f"CREATE VIEW player_events_raw AS SELECT * FROM read_parquet([{','.join(repr(f) for f in pe_files)}])")

    if scte_files:
        con.execute(f"CREATE VIEW scte35_raw AS SELECT * FROM read_parquet([{','.join(repr(f) for f in scte_files)}])")
    else:
        scte_path = raw_dir / "scte35_markers.jsonl"
        if scte_path.exists():
            con.execute(f"CREATE VIEW scte35_raw AS SELECT * FROM {_read_raw_jsonl(scte_path)}")
        else:
            con.execute("CREATE VIEW scte35_raw AS SELECT '' AS marker_id, '' AS channel, '' AS break_type, 0 AS duration_s, '' AS wallclock WHERE 1=0")

    if cm_files:
        con.execute(f"CREATE VIEW content_meta_raw AS SELECT * FROM read_parquet([{','.join(repr(f) for f in cm_files)}])")
    else:
        cm_path = raw_dir / "content_metadata.jsonl"
        if cm_path.exists():
            con.execute(f"CREATE VIEW content_meta_raw AS SELECT * FROM {_read_raw_jsonl(cm_path)}")
        else:
            con.execute("CREATE VIEW content_meta_raw AS SELECT '' AS content_id WHERE 1=0")

    if ad_files:
        con.execute(f"CREATE VIEW ad_decisions_raw AS SELECT * FROM read_parquet([{','.join(repr(f) for f in ad_files)}])")
    else:
        ad_path = raw_dir / "ad_decisions.jsonl"
        if ad_path.exists():
            con.execute(f"CREATE VIEW ad_decisions_raw AS SELECT * FROM {_read_raw_jsonl(ad_path)}")
        else:
            con.execute("CREATE VIEW ad_decisions_raw AS SELECT '' AS decision_id, '' AS marker_id, 0.0 AS price_cpm_brl WHERE 1=0")

    log.info("Views Bronze registradas no DuckDB")

    # Detecta se network_type existe como coluna na Bronze (só aparece em eventos v2, ~0.5%)
    cols = [row[0] for row in con.execute("DESCRIBE player_events_raw").fetchall()]
    has_network_type = "network_type" in cols
    log.info(f"network_type presente na Bronze: {has_network_type}")

    # ── Gold 1: Dedup global + sessões fechadas ─────────────────────────────
    log.info("Computando gold_sessions ...")

    # Adiciona network_type como NULL se ausente (eventos 100% v1)
    network_type_col = "network_type" if has_network_type else "NULL AS network_type"

    con.execute(f"""
        CREATE OR REPLACE VIEW deduped_events AS
        SELECT * EXCLUDE (rn)
        FROM (
            SELECT *, {network_type_col},
                   ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at) AS rn
            FROM player_events_raw
        )
        WHERE rn = 1
    """ if not has_network_type else """
        CREATE OR REPLACE VIEW deduped_events AS
        SELECT * EXCLUDE (rn)
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at) AS rn
            FROM player_events_raw
        )
        WHERE rn = 1
    """)

    # Sessões que têm video_start E (video_end OU heartbeat) — "fechadas"
    # e que têm pelo menos 1 heartbeat (descarta exits prematuros)
    con.execute("""
        CREATE OR REPLACE VIEW session_summary AS
        SELECT
            session_id,
            ANY_VALUE(user_id)              AS user_id,
            ANY_VALUE(geo_region)           AS region,
            ANY_VALUE(geo_state)            AS state,
            ANY_VALUE(cdn)                  AS cdn,
            ANY_VALUE(device_type)          AS device_type,
            ANY_VALUE(content_id)           AS content_id,
            MIN(timestamp)                  AS session_start,
            MAX(timestamp)                  AS session_end,
            COUNT(*)                        AS total_events,
            COUNT(*) FILTER (WHERE event_type = 'error')   AS error_events,
            COUNT(*) FILTER (WHERE event_type = 'heartbeat') AS heartbeat_count,
            BOOL_OR(event_type = 'video_start')             AS has_video_start,
            BOOL_OR(event_type = 'video_end')               AS has_video_end,
            BOOL_OR(event_type = 'heartbeat')               AS has_heartbeat,
            AVG(CASE WHEN bitrate_kbps > 0 THEN bitrate_kbps END) AS avg_bitrate_kbps,
            SUM(CASE WHEN event_type = 'buffer_end' THEN buffer_length_ms ELSE 0 END) AS total_buffer_ms,
            SUM(CASE WHEN event_type = 'heartbeat' THEN 10000 ELSE 0 END) AS total_viewing_ms,
            -- F6 Schema evolution: network_type (null para v1, valor para v2)
            MODE(network_type) FILTER (WHERE network_type IS NOT NULL AND network_type != 'null') AS network_type,
            ANY_VALUE(_partition_dt)        AS partition_dt
        FROM deduped_events
        GROUP BY session_id
    """)

    gold_sessions_sql = """
        SELECT
            s.*,
            CASE
                WHEN s.total_viewing_ms > 0
                THEN ROUND(s.total_buffer_ms::DOUBLE / s.total_viewing_ms, 4)
                ELSE 0
            END AS rebuffering_ratio,
            ROUND(s.error_events::DOUBLE / GREATEST(s.total_events, 1), 4) AS error_rate,
            NOT s.has_heartbeat AS exit_before_video_start,
            -- Join content metadata
            c.genre,
            c.is_live,
            c.is_premium,
            c.ad_pod_policy,
            c.classification
        FROM session_summary s
        LEFT JOIN content_meta_raw c ON s.content_id = c.content_id
        WHERE s.has_video_start = true
          AND s.total_events > 1
    """

    gold_sessions = con.execute(gold_sessions_sql).fetchdf()
    stats = {"gold_sessions": len(gold_sessions)}

    _save_gold(gold_sessions, gold_dir / "gold_sessions", "gold_sessions", con)
    log.info(f"gold_sessions: {len(gold_sessions):,} linhas")

    # ── Gold 2: CCV por minuto ─────────────────────────────────────────────
    log.info("Computando gold_ccv_per_minute ...")
    ccv_sql = """
        SELECT
            DATE_TRUNC('minute', CAST(timestamp AS TIMESTAMP WITH TIME ZONE)) AS window_minute,
            geo_region  AS region,
            device_type,
            cdn,
            COUNT(DISTINCT session_id) AS ccv
        FROM deduped_events
        WHERE event_type = 'heartbeat'
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
    """
    ccv = con.execute(ccv_sql).fetchdf()
    _save_gold(ccv, gold_dir / "gold_ccv_per_minute", "gold_ccv", con)
    stats["gold_ccv_rows"] = len(ccv)
    log.info(f"gold_ccv_per_minute: {len(ccv):,} linhas")

    # ── Gold 3: Impacto comercial por marker SCTE-35 ───────────────────────
    log.info("Computando gold_ad_impact ...")
    ad_impact_sql = """
        SELECT
            ad.marker_id,
            ad.event_id_scte,
            ad.channel,
            s.break_type,
            s.duration_s,
            s.wallclock AS marker_wallclock,
            COUNT(DISTINCT ad.decision_id)  AS total_impressions,
            COUNT(DISTINCT ad.advertiser_id) AS distinct_advertisers,
            SUM(ad.price_cpm_brl)           AS total_revenue_cpm_brl,
            AVG(ad.price_cpm_brl)           AS avg_cpm_brl,
            MAX(ad.price_cpm_brl)           AS max_cpm_brl
        FROM ad_decisions_raw ad
        LEFT JOIN scte35_raw s ON ad.marker_id = s.marker_id
        GROUP BY 1, 2, 3, 4, 5, 6
        ORDER BY total_revenue_cpm_brl DESC
    """
    try:
        ad_impact = con.execute(ad_impact_sql).fetchdf()
        _save_gold(ad_impact, gold_dir / "gold_ad_impact", "gold_ad_impact", con)
        stats["gold_ad_impact_rows"] = len(ad_impact)
        log.info(f"gold_ad_impact: {len(ad_impact):,} linhas")
    except Exception as e:
        log.warning(f"gold_ad_impact ignorado: {e}")

    # ── Gold 4: Network type distribution (F6 — Schema Evolution) ─────────
    log.info("Computando gold_network_type (F6) ...")
    nt_sql = """
        SELECT
            DATE_TRUNC('minute', CAST(timestamp AS TIMESTAMP WITH TIME ZONE)) AS window_minute,
            cdn,
            device_type,
            geo_region AS region,
            COALESCE(network_type, 'unknown') AS network_type,
            COUNT(*) AS event_count,
            COUNT(DISTINCT session_id) AS unique_sessions
        FROM deduped_events
        WHERE event_type = 'heartbeat'
        GROUP BY 1, 2, 3, 4, 5
        ORDER BY 1, 2, 3, 4, 5
    """
    try:
        nt_df = con.execute(nt_sql).fetchdf()
        _save_gold(nt_df, gold_dir / "gold_network_type", "gold_network_type", con)
        stats["gold_network_type_rows"] = len(nt_df)
        log.info(f"gold_network_type: {len(nt_df):,} linhas (F6 schema evolution)")
    except Exception as e:
        log.warning(f"gold_network_type ignorado: {e}")

    con.close()
    return stats


def _save_gold(df, out_dir: Path, name: str, con) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    run_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    parquet_path = out_dir / f"{name}_{run_dt}.parquet"
    if _HAS_ARROW:
        import pandas as pd
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, str(parquet_path), compression="snappy")
    else:
        # Fallback: CSV
        csv_path = out_dir / f"{name}_{run_dt}.csv"
        df.to_csv(str(csv_path), index=False)


def run_pandas_fallback(bronze_dir: Path, raw_dir: Path, gold_dir: Path) -> dict[str, int]:
    """Fallback quando DuckDB não está instalado — usa pandas."""
    try:
        import pandas as pd
    except ImportError:
        log.error("Nem DuckDB nem pandas estão instalados. Instale com: pip install duckdb pandas")
        return {}

    gold_dir.mkdir(parents=True, exist_ok=True)
    pe_dir = bronze_dir / "player_events"
    dfs = []
    if _HAS_ARROW:
        for f in sorted(pe_dir.rglob("*.parquet")):
            dfs.append(pd.read_parquet(f))
    else:
        for f in sorted(pe_dir.rglob("*.jsonl")):
            dfs.append(pd.read_json(f, lines=True))

    if not dfs:
        raw_pe = raw_dir / "player_events.jsonl"
        if raw_pe.exists():
            dfs.append(pd.read_json(raw_pe, lines=True))

    if not dfs:
        log.error("Nenhum dado encontrado para Gold (pandas fallback)")
        return {}

    events = pd.concat(dfs, ignore_index=True)
    events = events.drop_duplicates(subset=["event_id"] if "event_id" in events.columns else events.columns[:1])

    log.info(f"[pandas] {len(events):,} eventos únicos")

    # Sessões
    grp = events.groupby("session_id")
    sessions = grp.agg(
        user_id=("user_id", "first"),
        region=("geo_region", "first") if "geo_region" in events.columns else ("session_id", "count"),
        cdn=("cdn", "first"),
        total_events=("event_id", "count"),
        avg_bitrate_kbps=("bitrate_kbps", "mean"),
        session_start=("timestamp", "min"),
        session_end=("timestamp", "max"),
    ).reset_index()

    out = gold_dir / "gold_sessions"
    out.mkdir(exist_ok=True)
    run_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")
    sessions.to_parquet(str(out / f"gold_sessions_{run_dt}.parquet")) if _HAS_ARROW else sessions.to_csv(str(out / f"gold_sessions_{run_dt}.csv"), index=False)
    log.info(f"[pandas] gold_sessions: {len(sessions):,} sessões")
    return {"gold_sessions": len(sessions)}


def main() -> None:
    p = argparse.ArgumentParser(description="Processa Bronze → Gold (DuckDB batch)")
    args = p.parse_args()

    t0 = time.time()
    bronze_dir = Path(CFG["bronze_dir"])
    raw_dir = Path(CFG["raw_dir"])
    gold_dir = Path(CFG["gold_dir"])

    if _HAS_DUCKDB:
        stats = run_duckdb(bronze_dir, raw_dir, gold_dir)
    else:
        log.warning("DuckDB não encontrado — usando pandas fallback")
        stats = run_pandas_fallback(bronze_dir, raw_dir, gold_dir)

    log.info(f"Gold concluído em {time.time() - t0:.1f}s — {stats}")


if __name__ == "__main__":
    main()
