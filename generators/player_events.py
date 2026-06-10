"""player_events.py — Stream A: telemetria de player (CMCD-like)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterator

from .common import (
    APP_VERSIONS, ArrivalCurve, BITRATE_LADDER_KBPS, CDN_POPULATION,
    DEVICE_POPULATION, ERROR_CODES, GEO_POPULATION, ISP_POPULATION,
    make_rng, parse_iso, stable_user_hash, to_iso_ms, uuid_from_rng,
    weighted_choice, weighted_choice_tuple,
)

CONTENT_ID = "live-brasileirao-final-2026"
CHANNEL = "live-brasileirao-final-2026"
HEARTBEAT_INTERVAL_S = 10
HEARTBEAT_JITTER_S = 2


def _pick_session_profile(rng, cfg, session_idx: int) -> dict[str, Any]:
    dev = weighted_choice_tuple(rng, DEVICE_POPULATION)
    geo = weighted_choice_tuple(rng, GEO_POPULATION)
    cdn = weighted_choice_tuple(rng, CDN_POPULATION)
    isp = weighted_choice_tuple(rng, ISP_POPULATION)
    skew_s = rng.uniform(-cfg["device_clock_skew_seconds"], cfg["device_clock_skew_seconds"])
    duration_s = int(rng.lognormvariate(mu=7.8, sigma=0.7))
    duration_s = max(60, min(duration_s, cfg["event_duration_minutes"] * 60))
    return {
        "session_id": uuid_from_rng(rng),
        "user_id": stable_user_hash(cfg["seed"], session_idx),
        "device": {"type": dev[1], "model": dev[2], "os": dev[3], "app_version": rng.choice(APP_VERSIONS)},
        "geo": {"region": geo[1], "state": geo[2], "city": rng.choice(geo[3]), "isp": isp[1]},
        "cdn": cdn[1],
        "clock_skew_s": skew_s,
        "duration_s": duration_s,
        "starting_bitrate_kbps": weighted_choice(rng, BITRATE_LADDER_KBPS),
    }


def _in_degradation_window(elapsed_s: int, cfg) -> bool:
    start_min, end_min = cfg["cdn_b_degradation_window_min"]
    return start_min * 60 <= elapsed_s < end_min * 60


def _emit_event(rng, session, event_type, real_wallclock, cfg, playhead_s, bitrate_kbps, buffer_length_ms, error_code=None):
    reported_ts = real_wallclock + timedelta(seconds=session["clock_skew_s"])
    evt: dict[str, Any] = {
        "event_id": uuid_from_rng(rng),
        "session_id": session["session_id"],
        "user_id": session["user_id"],
        "timestamp": to_iso_ms(reported_ts),
        "event_type": event_type,
        "content_id": CONTENT_ID,
        "is_live": True,
        "device": session["device"],
        "geo": session["geo"],
        "cdn": session["cdn"],
        "bitrate_kbps": bitrate_kbps,
        "buffer_length_ms": buffer_length_ms,
        "playhead_position_s": playhead_s,
        "error_code": error_code,
    }
    if rng.random() < cfg["schema_v2_rate"]:
        evt["schema_version"] = "v2"
        evt["network_type"] = rng.choices(["wifi", "cellular", "ethernet", "unknown"], weights=[0.55, 0.30, 0.10, 0.05], k=1)[0]
    return evt


def _generate_session_events(rng, session, session_start, cfg) -> Iterator[dict[str, Any]]:
    duration_s = session["duration_s"]
    event_start = parse_iso(cfg["event_start_utc"])
    elapsed_at_start = int((session_start - event_start).total_seconds())
    current_bitrate = session["starting_bitrate_kbps"]
    current_buffer_ms = rng.randint(8000, 15000)
    playhead = 0
    yield _emit_event(rng, session, "video_start", session_start, cfg, playhead, current_bitrate, current_buffer_ms)
    t = 0
    in_ad_break = False
    while t < duration_s:
        step = HEARTBEAT_INTERVAL_S + rng.randint(-HEARTBEAT_JITTER_S, HEARTBEAT_JITTER_S)
        t += step
        playhead += step
        wallclock = session_start + timedelta(seconds=t)
        elapsed_global = elapsed_at_start + t
        buffer_prob = 0.015
        if session["cdn"] == "cdn-b" and _in_degradation_window(elapsed_global, cfg):
            buffer_prob = 0.18
        if rng.random() < buffer_prob:
            current_buffer_ms = max(500, current_buffer_ms - rng.randint(3000, 8000))
            yield _emit_event(rng, session, "buffer_start", wallclock, cfg, playhead, current_bitrate, current_buffer_ms)
            max_rebuf_ms = 8000 if buffer_prob > 0.05 else 3000
            rebuf_ms = rng.randint(500, max_rebuf_ms)
            wallclock_end = wallclock + timedelta(milliseconds=rebuf_ms)
            current_buffer_ms = rng.randint(10000, 18000)
            yield _emit_event(rng, session, "buffer_end", wallclock_end, cfg, playhead, current_bitrate, current_buffer_ms)
        error_prob = 0.0005
        if session["cdn"] == "cdn-b" and _in_degradation_window(elapsed_global, cfg):
            error_prob = 0.015
        if rng.random() < error_prob:
            err_code = weighted_choice(rng, ERROR_CODES)
            yield _emit_event(rng, session, "error", wallclock, cfg, playhead, current_bitrate, current_buffer_ms, error_code=err_code)
            return
        if rng.random() < 0.05:
            new_bitrate = weighted_choice(rng, BITRATE_LADDER_KBPS)
            if new_bitrate != current_bitrate:
                current_bitrate = new_bitrate
                yield _emit_event(rng, session, "bitrate_switch", wallclock, cfg, playhead, current_bitrate, current_buffer_ms)
        if not in_ad_break and 47 * 60 <= elapsed_global < 50 * 60 and rng.random() < 0.4:
            in_ad_break = True
            yield _emit_event(rng, session, "ad_start", wallclock, cfg, playhead, current_bitrate, current_buffer_ms)
        elif in_ad_break and elapsed_global >= 50 * 60:
            in_ad_break = False
            yield _emit_event(rng, session, "ad_end", wallclock, cfg, playhead, current_bitrate, current_buffer_ms)
        if not in_ad_break:
            yield _emit_event(rng, session, "heartbeat", wallclock, cfg, playhead, current_bitrate, current_buffer_ms)
    end_wallclock = session_start + timedelta(seconds=duration_s)
    yield _emit_event(rng, session, "video_end", end_wallclock, cfg, playhead, current_bitrate, current_buffer_ms)


def _apply_out_of_order_and_dupes(events, rng, cfg):
    if not events:
        return events
    duplicated = []
    for evt in events:
        duplicated.append(evt)
        if rng.random() < cfg["duplicate_rate"]:
            duplicated.append(dict(evt))
    duplicated.sort(key=lambda e: e["timestamp"])
    max_ooo_s = cfg["out_of_order_max_seconds"]
    frame_size = max_ooo_s * 2
    n = len(duplicated)
    i = 0
    while i < n:
        j = min(i + frame_size, n)
        sub = duplicated[i:j]
        rng.shuffle(sub)
        duplicated[i:j] = sub
        i = j
    return duplicated


def generate(cfg: dict[str, Any]) -> Path:
    rng = make_rng(cfg["seed"], salt="player_events")
    event_start = parse_iso(cfg["event_start_utc"])
    curve = ArrivalCurve(
        duration_min=cfg["event_duration_minutes"],
        peak_min=60,
        halftime_min=50,
        rng=make_rng(cfg["seed"], salt="arrival_curve"),
    )
    output_dir = Path(cfg["output_dir"])
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "player_events.jsonl"
    all_events: list[dict[str, Any]] = []
    n_sessions = cfg["n_sessions"]
    print(f"[player_events] gerando {n_sessions} sessões...")
    for idx in range(n_sessions):
        session = _pick_session_profile(rng, cfg, idx)
        offset_s = curve.arrival_time_offset_sec()
        session_start = event_start + timedelta(seconds=offset_s)
        all_events.extend(_generate_session_events(rng, session, session_start, cfg))
        if (idx + 1) % 500 == 0:
            print(f"  ...{idx + 1}/{n_sessions} sessões processadas")
    print(f"[player_events] {len(all_events)} eventos brutos; aplicando OOO + dupes...")
    all_events = _apply_out_of_order_and_dupes(all_events, rng, cfg)
    print(f"[player_events] escrevendo {len(all_events)} linhas em {output_path}")
    with output_path.open("w", encoding="utf-8") as f:
        for evt in all_events:
            f.write(json.dumps(evt, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")
    return output_path
