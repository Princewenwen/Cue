"""On-Demand 4K Multi-Torrent Swarm Racer & Sequential Watch-While-Downloading (`边下边看`) Service.

Key design guarantees:
1. Genuine Feature Matching: Filters out derivative documentaries (`...中的科学`, `Making of`),
   raw BDMV/ISO/DIY folders, and mismatched multi-episode packs when searching movies.
2. Multi-Torrent Swarm Racing (`并发赛马择优`): Concurrently probes up to 5 candidate magnets
   in `libtorrent` (IPv4-optimized + 18 trackers + DHT bootstrap), keeping the fastest live swarm
   and discarding dead/slow torrents automatically.
3. Zero Queue Clogging (`确认观看才持续下载`):
   - User-initiated requests preempt idle background jobs immediately (never stuck in queue).
   - Warms only the opening ~75s buffer and enters `0 KB/s` standby until real playback begins
     (Web `/watch` or Living-Room TV), automatically pausing again 3 minutes after playback stops
     unless `full_preload=True` ("全片离线下载") was explicitly requested.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import http.server
import json
import os
import re
import secrets
import shutil
import socketserver
import sqlite3
import subprocess
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field

from .connectors import (
    _FULL_PACK_RE,
    GatewaySource,
    _candidate_matches,
    _extract_resolution,
    _extract_size_bytes,
    _is_derivative_extra,
    _is_raw_disc,
    _is_single_episode,
    normalize,
)
from .core import normalize_magnet
from .engine import DEFAULT_PUBLIC_GATEWAY

try:
    import libtorrent as lt
except ImportError:  # pragma: no cover
    lt = None  # type: ignore[assignment]

VIDEO_EXTS = {".mkv", ".mp4", ".m4v", ".ts", ".m2ts", ".mov", ".webm", ".avi"}
_NEEDS_TAIL_MOOV_EXTS = {".mp4", ".m4v", ".mov"}
_SAMPLE_OR_EXTRA_FILE_RE = re.compile(
    r"(?:^|[/\\._\-\s])(?:sample|proof|trailers?|featurettes?|extras?|"
    r"behind[\s._-]*the[\s._-]*scenes|making[\s._-]*of)(?:$|[/\\._\-\s])",
    re.IGNORECASE,
)

HEADER_WARM_BYTES = 6 * 1024 * 1024  # 6 MB opening header + first frames
TAIL_WARM_BYTES = 2 * 1024 * 1024  # 2 MB trailing MP4 moov (only required for MP4/MOV containers)
READAHEAD_BYTES = 64 * 1024 * 1024  # 64 MB sliding super read-ahead ahead of playback
STANDBY_BUFFER_SECS = 28.0  # Pause at ~28s buffered (~7 segments) until viewer actually starts playing
STREAM_ACTIVE_WINDOW_SECS = 180.0  # Auto-pause 3 min after viewer closes player (unless full_preload)

CURATED_4K_POOL: list[dict] = [
    {"title": "沙丘2", "year": 2024, "is_tv": False, "rating": "8.2", "douban_id": "35575567", "cover": "https://img9.doubanio.com/view/photo/m_ratio_poster/public/p2905327559.jpg"},
    {"title": "奥本海默", "year": 2023, "is_tv": False, "rating": "8.8", "douban_id": "35593344", "cover": "https://img2.doubanio.com/view/photo/m_ratio_poster/public/p2897207512.jpg"},
    {"title": "星际穿越", "year": 2014, "is_tv": False, "rating": "9.4", "douban_id": "1889243", "cover": "https://img3.doubanio.com/view/photo/m_ratio_poster/public/p2614988097.jpg"},
    {"title": "银翼杀手2049", "year": 2017, "is_tv": False, "rating": "8.3", "douban_id": "10512661", "cover": "https://img3.doubanio.com/view/photo/m_ratio_poster/public/p2501864539.jpg"},
    {"title": "蜘蛛侠：纵横宇宙", "year": 2023, "is_tv": False, "rating": "8.5", "douban_id": "26374197", "cover": "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p2892652299.jpg"},
    {"title": "流浪地球2", "year": 2023, "is_tv": False, "rating": "8.3", "douban_id": "35267208", "cover": "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p2885955777.jpg"},
    {"title": "盗梦空间", "year": 2010, "is_tv": False, "rating": "9.4", "douban_id": "3541415", "cover": "https://img9.doubanio.com/view/photo/m_ratio_poster/public/p513344864.jpg"},
    {"title": "寄生虫", "year": 2019, "is_tv": False, "rating": "8.8", "douban_id": "27010768", "cover": "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p2561439800.jpg"},
    {"title": "庆余年 第二季", "year": 2024, "is_tv": True, "rating": "7.3", "douban_id": "34937650", "cover": "https://img9.doubanio.com/view/photo/m_ratio_poster/public/p2908141454.jpg"},
    {"title": "三体", "year": 2023, "is_tv": True, "rating": "8.7", "douban_id": "26647087", "cover": "https://img2.doubanio.com/view/photo/m_ratio_poster/public/p2886492721.jpg"},
    {"title": "绝命毒师 第一季", "year": 2008, "is_tv": True, "rating": "9.2", "douban_id": "2373195", "cover": "https://img2.doubanio.com/view/photo/m_ratio_poster/public/p1417684522.jpg"},
    {"title": "幕府将军", "year": 2024, "is_tv": True, "rating": "8.4", "douban_id": "30291829", "cover": "https://img9.doubanio.com/view/photo/m_ratio_poster/public/p2903864175.jpg"},
]

PUBLIC_TRACKER_LIST = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://tracker.openbittorrent.com:6969/announce",
    "udp://explodie.org:6969/announce",
    "udp://opentracker.io:6969/announce",
    "udp://p4p.arenabg.com:1337/announce",
    "udp://tracker.dler.org:6969/announce",
    "udp://uploads.gamecoast.net:6969/announce",
    "udp://tracker.skyts.net:6969/announce",
    "http://tracker.opentrackr.org:1337/announce",
    "http://tracker.gbitt.info:80/announce",
    "http://tracker.bt4g.com:2095/announce",
]

DHT_BOOTSTRAP_NODES = (
    "router.bittorrent.com:6881,"
    "dht.transmissionbt.com:6881,"
    "router.utorrent.com:6881,"
    "dht.aelitis.com:6881,"
    "dht.libtorrent.org:25401"
)


def _local_tz() -> ZoneInfo:
    tz_name = (os.environ.get("TZ") or "America/Chicago").strip()
    try:
        return ZoneInfo(tz_name)
    except Exception:
        return ZoneInfo("UTC")


def current_period_keys(now_ts: float | None = None) -> tuple[str, str]:
    now = dt.datetime.fromtimestamp(now_ts if now_ts is not None else time.time(), tz=_local_tz())
    day_key = now.strftime("%Y-%m-%d")
    iso_year, iso_week, _ = now.isocalendar()
    week_key = f"{iso_year}-W{iso_week:02d}"
    return day_key, week_key


def sign_hls_access(secret: str, item_id: str, ep_idx: int, exp_ts: int) -> str:
    msg = f"{exp_ts}:{item_id}:{ep_idx}".encode("utf-8")
    return hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()[:32]


def verify_hls_access(
    secret: str, sig: str, item_id: str, ep_idx: int, exp_ts: int, now_ts: float | None = None
) -> bool:
    now = now_ts if now_ts is not None else time.time()
    if exp_ts < now or not sig or not secret:
        return False
    expected = sign_hls_access(secret, item_id, ep_idx, exp_ts)
    return hmac.compare_digest(sig.encode("utf-8"), expected.encode("utf-8"))


def _natural_sort_key(path: Path) -> list:
    parts = re.split(r"(\d+)", path.name.casefold())
    return [int(p) if p.isdigit() else p for p in parts]


def rank_streamable_candidates(
    title: str,
    year: int | None,
    candidates: list[dict],
    *,
    is_tv: bool = False,
    max_bytes: int = 88 * 1024**3,
    limit: int = 5,
) -> list[dict]:
    """Return top `limit` genuine streamable feature candidates for multi-torrent swarm racing."""
    clean_pool: list[dict] = []
    for c in candidates:
        full_name = f"{c.get('name', '')} {c.get('title', '')}"
        if _is_raw_disc(full_name):
            continue
        if _is_derivative_extra(full_name, title):
            continue
        # When searching a movie, exclude multi-episode series/documentary packs (e.g. [全20集])
        if not is_tv and _FULL_PACK_RE.search(full_name) and not _FULL_PACK_RE.search(title):
            continue
        sz = _extract_size_bytes(c)
        if sz > max_bytes:
            continue
        clean_pool.append(c)

    strict_matched = [c for c in clean_pool if _candidate_matches(title, year, c)]
    working = strict_matched if strict_matched else clean_pool

    def _score(r: dict) -> tuple:
        name = f"{r.get('name', '')} {r.get('title', '')}"
        res = _extract_resolution(r)
        sz = _extract_size_bytes(r)
        r_year = r.get("year")
        exact_year = int(bool(year and r_year and int(r_year) == int(year)))
        not_single = int(not _is_single_episode(name)) if is_tv else 1
        not_remux = int(not bool(re.search(r"\bremux\b", name, re.I)))
        # Sweet-spot 12GB-48GB non-REMUX 4K encodes have highest peer counts & ideal 2.5-4.0 MB/s bitrate
        sweet_size = 2 if (not_remux and 8 * 1024**3 <= sz <= 48 * 1024**3) else (1 if (0 < sz <= 52 * 1024**3) else 0)
        has_hdr = int(bool(re.search(r"(?i)杜比视界|dolby\s*vision|\bdovi\b|\bdv\b|hdr", name)))
        has_sub = int(bool(re.search(r"中字|中文字幕|简繁|双语|国英|国粤|特效", name)))
        return (not_single, res >= 2160, exact_year, sweet_size, not_remux, res, has_sub + has_hdr, -abs(sz - 28 * 1024**3))

    ranked = sorted(working, key=_score, reverse=True)
    deduped: list[dict] = []
    seen: set[str] = set()
    for c in ranked:
        key = str(c.get("magnet") or c.get("ref") or c.get("id") or c.get("name") or "").strip()
        if not key or key in seen:
            continue
        seen.add(key)
        deduped.append(c)
        if len(deduped) >= limit:
            break
    return deduped


def choose_streamable_4k_candidate(
    title: str,
    year: int | None,
    candidates: list[dict],
    max_bytes: int = 88 * 1024**3,
) -> dict | None:
    """Select single best streamable 4K/1080P release (filtering out raw BDMV/ISO and documentaries)."""
    ranked = rank_streamable_candidates(title, year, candidates, max_bytes=max_bytes, limit=1)
    return ranked[0] if ranked else None


_EXTINF_RE = re.compile(r"^#EXTINF:([0-9]+(?:\.[0-9]+)?)", re.M)


def inspect_hls_playlist(ep_dir: Path) -> dict:
    """Inspect a progressive or finished fMP4 HLS directory for playable segments and buffered duration."""
    init_ok = (ep_dir / "init.mp4").is_file() and (ep_dir / "init.mp4").stat().st_size > 64
    m3u8_path = ep_dir / "index.m3u8"
    if not m3u8_path.is_file():
        return {
            "has_init": init_ok,
            "seg_count": 0,
            "buffered_secs": 0.0,
            "ended": False,
            "playable": False,
            "storage_bytes": 0,
        }
    try:
        text = m3u8_path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        text = ""
    durations = [float(m.group(1)) for m in _EXTINF_RE.finditer(text)]
    seg_lines = [
        ln.strip()
        for ln in text.splitlines()
        if ln.strip() and not ln.strip().startswith("#") and ln.strip().endswith((".m4s", ".ts"))
    ]
    seg_count = len(seg_lines)
    buffered_secs = round(sum(durations), 1)
    ended = "#EXT-X-ENDLIST" in text
    try:
        storage_bytes = sum(
            f.stat().st_size
            for f in ep_dir.iterdir()
            if f.is_file() and not f.name.endswith(".tmp")
        )
    except OSError:
        storage_bytes = 0
    playable = bool(init_ok and (seg_count >= 2 or (seg_count >= 1 and ended)))
    return {
        "has_init": init_ok,
        "seg_count": seg_count,
        "buffered_secs": buffered_secs,
        "ended": ended,
        "playable": playable,
        "storage_bytes": storage_bytes,
    }


def prepare_hls_playlist_text(raw_text: str) -> str:
    """Inject `#EXT-X-START:TIME-OFFSET=0,PRECISE=YES` so EVENT playlists start at 00:00 instead of live edge."""
    if "#EXT-X-START:" in raw_text or "#EXTM3U" not in raw_text:
        return raw_text
    lines = raw_text.splitlines()
    out: list[str] = []
    inserted = False
    for ln in lines:
        out.append(ln)
        if not inserted and ln.strip().startswith("#EXT-X-VERSION:"):
            out.append("#EXT-X-START:TIME-OFFSET=0,PRECISE=YES")
            inserted = True
    if not inserted and out:
        out.insert(1, "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES")
    trailing = "\n" if raw_text.endswith("\n") else ""
    return "\n".join(out) + trailing


class PreloadStore:
    DEFAULTS = {
        "daily_limit_gb": "100",
        "weekly_limit_gb": "500",
        "max_storage_gb": "145",
        "max_dl_mbps": "100",
        "max_ul_kbps": "128",
        "stale_days": "14",
        "auto_preload": "0",
    }

    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.raw_dir = self.directory / "raw"
        self.hls_dir = self.directory / "hls"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.hls_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.directory / "preload.db"
        self._lock = threading.RLock()
        self._init_db()

    def _conn(self) -> sqlite3.Connection:
        c = sqlite3.connect(self.db_path, timeout=15.0)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        return c

    def _init_db(self) -> None:
        with self._lock, self._conn() as c:
            c.executescript(
                """
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS preload_items (
                    id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    title_norm TEXT NOT NULL,
                    is_tv INTEGER NOT NULL DEFAULT 0,
                    year INTEGER,
                    cover TEXT NOT NULL DEFAULT '',
                    douban_id TEXT NOT NULL DEFAULT '',
                    magnet TEXT NOT NULL DEFAULT '',
                    info_hash TEXT NOT NULL DEFAULT '',
                    release_name TEXT NOT NULL DEFAULT '',
                    resolution INTEGER NOT NULL DEFAULT 2160,
                    favorite INTEGER NOT NULL DEFAULT 1,
                    force_quota INTEGER NOT NULL DEFAULT 0,
                    full_preload INTEGER NOT NULL DEFAULT 0,
                    standby INTEGER NOT NULL DEFAULT 0,
                    candidates_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'queued',
                    aria2_gid TEXT NOT NULL DEFAULT '',
                    total_bytes INTEGER NOT NULL DEFAULT 0,
                    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                    speed_bps INTEGER NOT NULL DEFAULT 0,
                    episode_count INTEGER NOT NULL DEFAULT 0,
                    episodes_json TEXT NOT NULL DEFAULT '[]',
                    storage_bytes INTEGER NOT NULL DEFAULT 0,
                    buffered_secs REAL NOT NULL DEFAULT 0,
                    peers INTEGER NOT NULL DEFAULT 0,
                    focus_ep INTEGER NOT NULL DEFAULT 0,
                    error_msg TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    ready_at REAL,
                    last_watched_at REAL,
                    watch_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS traffic_daily (
                    day_key TEXT PRIMARY KEY,
                    bytes_used INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS traffic_weekly (
                    week_key TEXT PRIMARY KEY,
                    bytes_used INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS rotated_history (
                    title_norm TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    rotated_at REAL NOT NULL
                );
                """
            )
            existing_cols = {
                r["name"] for r in c.execute("PRAGMA table_info(preload_items)").fetchall()
            }
            for col_name, col_ddl in (
                ("buffered_secs", "REAL NOT NULL DEFAULT 0"),
                ("peers", "INTEGER NOT NULL DEFAULT 0"),
                ("focus_ep", "INTEGER NOT NULL DEFAULT 0"),
                ("full_preload", "INTEGER NOT NULL DEFAULT 0"),
                ("standby", "INTEGER NOT NULL DEFAULT 0"),
                ("candidates_json", "TEXT NOT NULL DEFAULT '[]'"),
            ):
                if col_name not in existing_cols:
                    c.execute(f"ALTER TABLE preload_items ADD COLUMN {col_name} {col_ddl}")
            for k, v in self.DEFAULTS.items():
                c.execute("INSERT OR IGNORE INTO settings(key, value) VALUES (?, ?)", (k, v))

    def settings(self) -> dict:
        with self._lock, self._conn() as c:
            rows = {r["key"]: r["value"] for r in c.execute("SELECT key, value FROM settings")}
        merged = {**self.DEFAULTS, **rows}
        return {
            "daily_limit_gb": max(1.0, float(merged["daily_limit_gb"])),
            "weekly_limit_gb": max(2.0, float(merged["weekly_limit_gb"])),
            "max_storage_gb": max(10.0, float(merged["max_storage_gb"])),
            "max_dl_mbps": max(2.0, float(merged["max_dl_mbps"])),
            "max_ul_kbps": max(16, int(float(merged["max_ul_kbps"]))),
            "stale_days": max(1, int(float(merged["stale_days"]))),
            "auto_preload": merged["auto_preload"] in ("1", "true", "yes"),
        }

    def save_settings(self, updates: dict) -> dict:
        with self._lock, self._conn() as c:
            for k in self.DEFAULTS:
                if k in updates and updates[k] is not None:
                    val = updates[k]
                    sval = ("1" if val else "0") if isinstance(val, bool) else str(val)
                    c.execute("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)", (k, sval))
        return self.settings()

    def record_traffic(self, delta_bytes: int, now_ts: float | None = None) -> None:
        if delta_bytes <= 0:
            return
        day_key, week_key = current_period_keys(now_ts)
        with self._lock, self._conn() as c:
            c.execute(
                "INSERT INTO traffic_daily(day_key, bytes_used) VALUES (?, ?) "
                "ON CONFLICT(day_key) DO UPDATE SET bytes_used = bytes_used + excluded.bytes_used",
                (day_key, int(delta_bytes)),
            )
            c.execute(
                "INSERT INTO traffic_weekly(week_key, bytes_used) VALUES (?, ?) "
                "ON CONFLICT(week_key) DO UPDATE SET bytes_used = bytes_used + excluded.bytes_used",
                (week_key, int(delta_bytes)),
            )

    def traffic_usage(self, now_ts: float | None = None) -> dict:
        day_key, week_key = current_period_keys(now_ts)
        st = self.settings()
        with self._lock, self._conn() as c:
            d_row = c.execute("SELECT bytes_used FROM traffic_daily WHERE day_key = ?", (day_key,)).fetchone()
            w_row = c.execute("SELECT bytes_used FROM traffic_weekly WHERE week_key = ?", (week_key,)).fetchone()
            s_row = c.execute(
                "SELECT COALESCE(SUM(storage_bytes), 0) AS used FROM preload_items "
                "WHERE status IN ('ready', 'streaming', 'paused_idle')"
            ).fetchone()
        today_b = int(d_row["bytes_used"]) if d_row else 0
        week_b = int(w_row["bytes_used"]) if w_row else 0
        daily_cap = int(st["daily_limit_gb"] * (1024**3))
        weekly_cap = int(st["weekly_limit_gb"] * (1024**3))
        storage_b = int(s_row["used"]) if s_row else 0
        storage_cap = int(st["max_storage_gb"] * (1024**3))
        return {
            "day_key": day_key,
            "week_key": week_key,
            "today_bytes": today_b,
            "daily_limit_bytes": daily_cap,
            "week_bytes": week_b,
            "weekly_limit_bytes": weekly_cap,
            "storage_bytes": storage_b,
            "max_storage_bytes": storage_cap,
            "quota_reached": today_b >= daily_cap or week_b >= weekly_cap,
            "quota_reason": (
                "已达今日下载限额"
                if today_b >= daily_cap
                else ("已达本周下载限额" if week_b >= weekly_cap else "")
            ),
        }

    def _row_to_dict(self, row: sqlite3.Row) -> dict:
        d = dict(row)
        d["is_tv"] = bool(d["is_tv"])
        d["favorite"] = bool(d["favorite"])
        d["force_quota"] = bool(d["force_quota"])
        d["full_preload"] = bool(d.get("full_preload"))
        d["standby"] = bool(d.get("standby"))
        d["buffered_secs"] = round(float(d.get("buffered_secs") or 0.0), 1)
        d["peers"] = int(d.get("peers") or 0)
        d["focus_ep"] = int(d.get("focus_ep") or 0)
        try:
            d["episodes"] = json.loads(d.pop("episodes_json", "[]") or "[]")
        except Exception:
            d["episodes"] = []
        try:
            d["candidates"] = json.loads(d.pop("candidates_json", "[]") or "[]")
        except Exception:
            d["candidates"] = []
        tot = int(d.get("total_bytes") or 0)
        dl = int(d.get("downloaded_bytes") or 0)
        if d["status"] == "ready":
            d["progress"] = 100.0
        elif tot > 0:
            d["progress"] = round(min(99.9, (dl * 100.0) / tot), 1)
        else:
            d["progress"] = 0.0
        d["playable"] = (
            d["status"] in ("streaming", "ready", "paused_idle")
            and int(d.get("episode_count") or 0) > 0
            and float(d.get("buffered_secs") or 0.0) > 0
        ) or (d["status"] == "ready" and int(d.get("episode_count") or 0) > 0)
        return d

    def list_items(self, include_rotated: bool = False) -> list[dict]:
        with self._lock, self._conn() as c:
            if include_rotated:
                rows = c.execute(
                    "SELECT * FROM preload_items ORDER BY favorite DESC, created_at DESC"
                ).fetchall()
            else:
                rows = c.execute(
                    "SELECT * FROM preload_items WHERE status != 'rotated' "
                    "ORDER BY CASE status "
                    "WHEN 'racing' THEN 0 "
                    "WHEN 'streaming' THEN 1 "
                    "WHEN 'downloading' THEN 2 "
                    "WHEN 'ready' THEN 3 "
                    "WHEN 'remuxing' THEN 4 "
                    "ELSE 5 END, "
                    "created_at DESC"
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def get_item(self, item_id: str) -> dict | None:
        with self._lock, self._conn() as c:
            row = c.execute("SELECT * FROM preload_items WHERE id = ?", (item_id,)).fetchone()
        return self._row_to_dict(row) if row else None

    def upsert_item(
        self,
        *,
        title: str,
        is_tv: bool = False,
        year: int | None = None,
        cover: str = "",
        douban_id: str = "",
        magnet: str = "",
        release_name: str = "",
        resolution: int = 2160,
        total_bytes: int = 0,
        favorite: bool = True,
        force_quota: bool = False,
        full_preload: bool = False,
        switch_release: bool = False,
        candidates: list[dict] | None = None,
    ) -> dict:
        clean_title = title.strip()
        tnorm = normalize(clean_title)
        if not tnorm:
            raise ValueError("片名不能为空")

        norm_cands: list[dict] = []
        for raw_c in candidates or []:
            cmag = str(raw_c.get("magnet") or "").strip()
            if not cmag:
                continue
            try:
                n_mag, n_hash = normalize_magnet(cmag)
            except ValueError:
                continue
            norm_cands.append(
                {
                    "magnet": n_mag,
                    "info_hash": n_hash,
                    "release_name": str(raw_c.get("release_name") or raw_c.get("name") or clean_title),
                    "resolution": int(raw_c.get("resolution") or 2160),
                    "total_bytes": int(raw_c.get("total_bytes") or raw_c.get("size") or 0),
                }
            )

        info_hash = ""
        norm_mag = ""
        if magnet.strip():
            norm_mag, info_hash = normalize_magnet(magnet.strip())
        elif norm_cands:
            norm_mag = norm_cands[0]["magnet"]
            info_hash = norm_cands[0]["info_hash"]
            release_name = release_name or norm_cands[0]["release_name"]
            resolution = resolution or norm_cands[0]["resolution"]
            total_bytes = total_bytes or norm_cands[0]["total_bytes"]

        now = time.time()
        cands_json = json.dumps(norm_cands, ensure_ascii=False)
        with self._lock, self._conn() as c:
            existing = c.execute(
                "SELECT * FROM preload_items WHERE title_norm = ? AND status != 'rotated'",
                (tnorm,),
            ).fetchone()
            if not existing and info_hash and len(norm_cands) <= 1:
                existing = c.execute(
                    "SELECT * FROM preload_items WHERE info_hash = ? AND status != 'rotated'",
                    (info_hash,),
                ).fetchone()
            if existing:
                ex_id = existing["id"]
                new_fav = 1 if (favorite or existing["favorite"]) else 0
                new_force = 1 if (force_quota or existing["force_quota"]) else 0
                new_full = 1 if (full_preload or existing["full_preload"]) else 0
                hash_changed = bool(switch_release and info_hash and existing["info_hash"] and info_hash != existing["info_hash"])
                if hash_changed:
                    self._cleanup_item_raw_dirs(ex_id)
                    shutil.rmtree(self.hls_dir / ex_id, ignore_errors=True)
                    next_status = "queued"
                    c.execute(
                        """
                        UPDATE preload_items
                        SET favorite = ?, force_quota = ?, full_preload = ?, standby = 0,
                            magnet = ?, info_hash = ?, release_name = ?, resolution = ?,
                            total_bytes = ?, downloaded_bytes = 0, speed_bps = 0, peers = 0,
                            episode_count = 0, episodes_json = '[]', storage_bytes = 0,
                            buffered_secs = 0, candidates_json = ?, status = ?, created_at = ?,
                            ready_at = NULL, error_msg = ''
                        WHERE id = ?
                        """,
                        (
                            new_fav,
                            new_force,
                            new_full,
                            norm_mag,
                            info_hash,
                            release_name or clean_title,
                            int(resolution or 2160),
                            int(total_bytes or 0),
                            cands_json,
                            next_status,
                            now,
                            ex_id,
                        ),
                    )
                    return self._row_to_dict(
                        c.execute("SELECT * FROM preload_items WHERE id = ?", (ex_id,)).fetchone()
                    )

                next_status = existing["status"]
                if next_status in ("failed", "paused_idle"):
                    next_status = "queued" if (norm_mag or existing["magnet"]) else "resolving"
                c.execute(
                    """
                    UPDATE preload_items
                    SET favorite = ?, force_quota = ?, full_preload = ?, standby = 0,
                        cover = CASE WHEN ? != '' THEN ? ELSE cover END,
                        douban_id = CASE WHEN ? != '' THEN ? ELSE douban_id END,
                        magnet = CASE WHEN ? != '' THEN ? ELSE magnet END,
                        info_hash = CASE WHEN ? != '' THEN ? ELSE info_hash END,
                        release_name = CASE WHEN ? != '' THEN ? ELSE release_name END,
                        candidates_json = CASE WHEN ? != '[]' THEN ? ELSE candidates_json END,
                        status = ?, created_at = ?,
                        error_msg = CASE WHEN ? IN ('queued', 'resolving') THEN '' ELSE error_msg END
                    WHERE id = ?
                    """,
                    (
                        new_fav,
                        new_force,
                        new_full,
                        cover,
                        cover,
                        douban_id,
                        douban_id,
                        norm_mag,
                        norm_mag,
                        info_hash,
                        info_hash,
                        release_name,
                        release_name,
                        cands_json,
                        cands_json,
                        next_status,
                        now,
                        next_status,
                        ex_id,
                    ),
                )
                return self._row_to_dict(
                    c.execute("SELECT * FROM preload_items WHERE id = ?", (ex_id,)).fetchone()
                )

            item_id = "pl_" + secrets.token_hex(6)
            init_status = "queued" if (norm_mag or norm_cands) else "resolving"
            c.execute(
                """
                INSERT INTO preload_items(
                    id, title, title_norm, is_tv, year, cover, douban_id,
                    magnet, info_hash, release_name, resolution, favorite, force_quota,
                    full_preload, candidates_json, status, total_bytes, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item_id,
                    clean_title,
                    tnorm,
                    1 if is_tv else 0,
                    year,
                    cover,
                    douban_id,
                    norm_mag,
                    info_hash,
                    release_name,
                    int(resolution or 2160),
                    1 if favorite else 0,
                    1 if force_quota else 0,
                    1 if full_preload else 0,
                    cands_json,
                    init_status,
                    int(total_bytes or 0),
                    now,
                ),
            )
            row = c.execute("SELECT * FROM preload_items WHERE id = ?", (item_id,)).fetchone()
            return self._row_to_dict(row)

    def update_item(self, item_id: str, **fields) -> dict | None:
        if not fields:
            return self.get_item(item_id)
        cols = []
        vals = []
        for k, v in fields.items():
            if k == "episodes":
                cols.append("episodes_json = ?")
                vals.append(json.dumps(v, ensure_ascii=False))
            elif k == "candidates":
                cols.append("candidates_json = ?")
                vals.append(json.dumps(v, ensure_ascii=False))
            elif isinstance(v, bool):
                cols.append(f"{k} = ?")
                vals.append(1 if v else 0)
            else:
                cols.append(f"{k} = ?")
                vals.append(v)
        vals.append(item_id)
        with self._lock, self._conn() as c:
            c.execute(f"UPDATE preload_items SET {', '.join(cols)} WHERE id = ?", vals)
            row = c.execute("SELECT * FROM preload_items WHERE id = ?", (item_id,)).fetchone()
        return self._row_to_dict(row) if row else None

    def mark_watched(self, item_id: str, now_ts: float | None = None) -> None:
        ts = now_ts if now_ts is not None else time.time()
        with self._lock, self._conn() as c:
            c.execute(
                "UPDATE preload_items SET last_watched_at = ?, watch_count = watch_count + 1 WHERE id = ?",
                (ts, item_id),
            )

    def _cleanup_item_raw_dirs(self, item_id: str) -> None:
        shutil.rmtree(self.raw_dir / item_id, ignore_errors=True)
        for p in self.raw_dir.glob(f"{item_id}_r*"):
            shutil.rmtree(p, ignore_errors=True)

    def remove_item_files_and_row(self, item_id: str, mark_rotated: bool = False) -> bool:
        with self._lock, self._conn() as c:
            row = c.execute("SELECT * FROM preload_items WHERE id = ?", (item_id,)).fetchone()
            if not row:
                return False
            self._cleanup_item_raw_dirs(item_id)
            shutil.rmtree(self.hls_dir / item_id, ignore_errors=True)
            if mark_rotated:
                c.execute(
                    "UPDATE preload_items SET status = 'rotated', storage_bytes = 0, speed_bps = 0, peers = 0 WHERE id = ?",
                    (item_id,),
                )
                c.execute(
                    "INSERT OR REPLACE INTO rotated_history(title_norm, title, rotated_at) VALUES (?, ?, ?)",
                    (row["title_norm"], row["title"], time.time()),
                )
            else:
                c.execute("DELETE FROM preload_items WHERE id = ?", (item_id,))
            return True

    def rotated_norms(self) -> set[str]:
        with self._lock, self._conn() as c:
            return {r["title_norm"] for r in c.execute("SELECT title_norm FROM rotated_history")}

    def evict_stale_items(self, manual_rotate: bool = False, now_ts: float | None = None) -> list[str]:
        now = now_ts if now_ts is not None else time.time()
        stale_sec = self.settings()["stale_days"] * 86400.0
        evicted: list[str] = []
        for it in self.list_items():
            if it["favorite"] or it["status"] not in ("ready", "paused_idle"):
                continue
            ref_ts = float(it.get("last_watched_at") or it.get("ready_at") or it["created_at"])
            if manual_rotate or (now - ref_ts) >= stale_sec:
                if self.remove_item_files_and_row(it["id"], mark_rotated=True):
                    evicted.append(it["title"])
        return evicted


def _probe_media_source(input_target: str, timeout: int = 35, *, seekable: bool = True) -> dict:
    probe_cmd = [
        "ffprobe",
        "-v",
        "quiet",
    ]
    if input_target.startswith("http://"):
        if not seekable:
            probe_cmd += ["-seekable", "0"]
        probe_cmd += ["-probesize", "5M", "-analyzeduration", "5000000"]
    probe_cmd += [
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        input_target,
    ]
    probe_raw = subprocess.check_output(probe_cmd, text=True, timeout=timeout)
    probe = json.loads(probe_raw or "{}")
    streams = probe.get("streams") or []
    v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    if not v_stream:
        raise ValueError("未检测到视频轨")
    a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)

    height = int(v_stream.get("height") or 0)
    width = int(v_stream.get("width") or 0)
    v_codec = str(v_stream.get("codec_name") or "").lower()
    v_tag = str(v_stream.get("codec_tag_string") or "").lower()
    a_codec = str(a_stream.get("codec_name") or "").lower() if a_stream else ""
    a_channels = int(a_stream.get("channels") or 2) if a_stream else 0
    duration = float((probe.get("format") or {}).get("duration") or 0.0)
    return {
        "has_audio": a_stream is not None,
        "width": width,
        "height": height or (2160 if width >= 3200 else 1080),
        "v_codec": v_codec,
        "v_tag": v_tag,
        "a_codec": a_codec,
        "a_channels": a_channels,
        "duration_sec": round(duration, 1),
    }


def _build_fmp4_hls_ffmpeg_cmd(
    input_target: str,
    out_dir: Path,
    meta: dict,
    *,
    event_mode: bool = False,
    seekable: bool = True,
) -> list[str]:
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error"]
    if input_target.startswith("http://"):
        if not seekable:
            cmd += ["-seekable", "0"]
        cmd += [
            "-reconnect",
            "1",
            "-reconnect_streamed",
            "1",
            "-reconnect_delay_max",
            "5",
            "-probesize",
            "5M",
            "-analyzeduration",
            "5000000",
        ]
    cmd += ["-i", input_target, "-map", "0:v:0"]
    if meta["has_audio"]:
        cmd += ["-map", "0:a:0"]
    cmd += ["-c:v", "copy", "-strict", "unofficial"]
    if meta["v_codec"] in ("hevc", "h265") and meta.get("v_tag") not in ("dvh1", "dvhe"):
        cmd += ["-tag:v", "hvc1"]
    if meta["has_audio"]:
        if meta["a_codec"] == "aac" and meta["a_channels"] <= 2:
            cmd += ["-c:a", "copy"]
        else:
            cmd += ["-c:a", "aac", "-b:a", "256k", "-ac", "2"]
    cmd += [
        "-sn",
        "-f",
        "hls",
        "-hls_time",
        "4" if event_mode else "6",
        "-hls_list_size",
        "0",
        "-hls_playlist_type",
        "event" if event_mode else "vod",
        "-hls_segment_type",
        "fmp4",
        "-hls_fmp4_init_filename",
        "init.mp4",
        "-hls_flags",
        "independent_segments+temp_file",
        "-hls_segment_filename",
        str(out_dir / "seg_%05d.m4s"),
        str(out_dir / "index.m3u8"),
    ]
    return cmd


def remux_media_to_fmp4_hls(src_file: Path, out_dir: Path) -> dict:
    """Losslessly copy 4K HEVC/H264 video (`-c:v copy`) into VOD fMP4 HLS segments (`init.mp4` + `seg_*.m4s`)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    meta = _probe_media_source(str(src_file), timeout=30)
    cmd = _build_fmp4_hls_ffmpeg_cmd(str(src_file), out_dir, meta, event_mode=False)
    subprocess.run(cmd, check=True, timeout=1800)
    m3u8_path = out_dir / "index.m3u8"
    if not m3u8_path.is_file() or "#EXTM3U" not in m3u8_path.read_text(encoding="utf-8", errors="ignore"):
        raise RuntimeError("HLS 清单生成失败")
    size_bytes = sum(f.stat().st_size for f in out_dir.iterdir() if f.is_file())
    return {
        "width": meta["width"],
        "height": meta["height"],
        "duration_sec": meta["duration_sec"],
        "storage_bytes": size_bytes,
    }


def _torrent_has_streamable_video(ti: Any) -> bool:
    """Reject raw BDMV / DVD disc structures or torrents with zero playable video files."""
    if ti is None:
        return False
    fs = ti.files()
    video_sizes: list[int] = []
    for fi in range(fs.num_files()):
        rel = fs.file_path(fi)
        norm_rel = rel.replace("\\", "/").upper()
        if "/BDMV/" in f"/{norm_rel}" or norm_rel.endswith((".BDMV", ".ISO", ".MPLS")):
            return False
        ext = Path(rel).suffix.lower()
        if ext in VIDEO_EXTS and int(fs.file_size(fi)) > 0:
            video_sizes.append(int(fs.file_size(fi)))
    return len(video_sizes) > 0


@dataclass
class _EpisodeFile:
    ep_idx: int
    file_index: int
    rel_path: str
    size: int
    name: str
    duration_sec: float = 0.0
    height: int = 2160


@dataclass
class _ActiveTorrentJob:
    item_id: str
    handle: Any
    raw_root: Path
    hls_root: Path
    metadata_ready: bool = False
    episodes: list[_EpisodeFile] = field(default_factory=list)
    focus_ep: int = 0
    last_accounted_bytes: int = 0
    remux_procs: dict[int, subprocess.Popen] = field(default_factory=dict)
    remux_threads: dict[int, threading.Thread] = field(default_factory=dict)
    remux_done: set[int] = field(default_factory=set)
    remux_errors: dict[int, str] = field(default_factory=dict)
    cancelled: threading.Event = field(default_factory=threading.Event)
    paused_for_quota: bool = False
    paused_for_standby: bool = False


class _LoopbackRangeHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class PreloadManager:
    """Multi-torrent swarm racer + sequential `libtorrent` + progressive `ffmpeg` EVENT-HLS engine."""

    def __init__(
        self,
        store: PreloadStore,
        *,
        gateway_url: str = DEFAULT_PUBLIC_GATEWAY,
        start_daemons: bool = True,
        enable_dht: bool = True,
        # Pure IPv4 default avoids unreachable IPv6 socket stalls inside Docker bridge containers
        listen_interfaces: str = "0.0.0.0:51413",
    ):
        self.store = store
        self.gateway_url = gateway_url
        self.start_daemons = start_daemons
        self.enable_dht = enable_dht
        self.listen_interfaces = listen_interfaces

        self.stop_event = threading.Event()
        self.wake_event = threading.Event()
        self.last_stream_ts: float = 0.0
        self.last_stream_item_id: str = ""

        self._lock = threading.RLock()
        self._lt_session: Any = None
        self._jobs: dict[str, _ActiveTorrentJob] = {}
        self._racing_ids: set[str] = set()
        self._race_threads: dict[str, threading.Thread] = {}
        self._range_server: _LoopbackRangeHTTPServer | None = None
        self._range_thread: threading.Thread | None = None
        self._range_secret = secrets.token_hex(16)
        self.range_port: int = 0

        self._thread: threading.Thread | None = None
        self._last_rotate_check: float = 0.0

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
        self._recover_interrupted_items()
        if not self.start_daemons:
            return
        self._start_range_server()
        self._start_libtorrent()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="preload-supervisor")
        self._thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self.wake_event.set()
        with self._lock:
            all_ids = list(
                set(self._jobs.keys()) | set(self._racing_ids) | set(self._race_threads.keys())
            )
        for item_id in all_ids:
            self.cancel_item(item_id)
        if self._thread:
            self._thread.join(timeout=4.0)
            self._thread = None
        if self._range_server:
            try:
                self._range_server.shutdown()
                self._range_server.server_close()
            except Exception:
                pass
            self._range_server = None
        self._lt_session = None

    def _recover_interrupted_items(self) -> None:
        """Park interrupted items safely on restart without auto-clogging the queue."""
        for it in self.store.list_items():
            if it["status"] in ("racing", "downloading", "streaming", "remuxing"):
                if it.get("playable"):
                    self.store.update_item(it["id"], status="paused_idle", standby=True, speed_bps=0, peers=0)
                elif it.get("full_preload") and it.get("magnet"):
                    self.store.update_item(it["id"], status="queued", speed_bps=0, peers=0)
                else:
                    self.store.update_item(it["id"], status="paused_idle", speed_bps=0, peers=0)

    def _start_range_server(self) -> None:
        if self._range_server is not None:
            return
        mgr = self

        class RangeHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _parse_req(self) -> tuple[_ActiveTorrentJob, _EpisodeFile] | None:
                parts = self.path.split("?", 1)[0].strip("/").split("/")
                if len(parts) != 4 or parts[0] != "raw" or not hmac.compare_digest(parts[1], mgr._range_secret):
                    self.send_error(403, "Forbidden")
                    return None
                item_id, ep_s = parts[2], parts[3]
                try:
                    ep_idx = int(ep_s)
                except ValueError:
                    self.send_error(404, "Bad episode")
                    return None
                job = mgr.get_job(item_id)
                if not job or job.cancelled.is_set():
                    self.send_error(404, "Job not active")
                    return None
                ep = next((e for e in job.episodes if e.ep_idx == ep_idx), None)
                if not ep or ep.size <= 0:
                    self.send_error(404, "Episode not ready")
                    return None
                return job, ep

            def do_HEAD(self) -> None:
                parsed = self._parse_req()
                if not parsed:
                    return
                _, ep = parsed
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", str(ep.size))
                self.send_header("Connection", "close")
                self.end_headers()

            def do_GET(self) -> None:
                parsed = self._parse_req()
                if not parsed:
                    return
                job, ep = parsed
                total = ep.size
                start = 0
                end = total - 1
                status = 200
                rng = (self.headers.get("Range") or "").strip()
                if rng.startswith("bytes="):
                    spec = rng[6:].split(",", 1)[0].strip()
                    if "-" in spec:
                        s_part, e_part = spec.split("-", 1)
                        try:
                            if s_part == "":
                                suffix = int(e_part)
                                start = max(0, total - suffix)
                            else:
                                start = int(s_part)
                                if e_part != "":
                                    end = min(total - 1, int(e_part))
                            if 0 <= start <= end < total:
                                status = 206
                            else:
                                self.send_response(416)
                                self.send_header("Content-Range", f"bytes */{total}")
                                self.send_header("Connection", "close")
                                self.end_headers()
                                return
                        except ValueError:
                            pass

                content_len = end - start + 1
                self.send_response(status)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                if status == 206:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                self.send_header("Content-Length", str(content_len))
                self.send_header("Connection", "close")
                self.end_headers()

                file_path = job.raw_root / ep.rel_path
                offset = start
                chunk_sz = 65536
                fd: int | None = None
                try:
                    while offset <= end:
                        want = min(chunk_sz, end - offset + 1)
                        if not mgr.wait_for_file_range(job, ep, offset, want):
                            return
                        if fd is None:
                            fd = os.open(file_path, os.O_RDONLY)
                        data = os.pread(fd, want, offset)
                        if not data:
                            time.sleep(0.05)
                            data = os.pread(fd, want, offset)
                            if not data:
                                return
                        self.wfile.write(data)
                        offset += len(data)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    return
                finally:
                    if fd is not None:
                        try:
                            os.close(fd)
                        except OSError:
                            pass

        self._range_server = _LoopbackRangeHTTPServer(("127.0.0.1", 0), RangeHandler)
        self.range_port = int(self._range_server.server_address[1])
        self._range_thread = threading.Thread(
            target=self._range_server.serve_forever,
            daemon=True,
            name="preload-range-http",
        )
        self._range_thread.start()

    def _start_libtorrent(self) -> None:
        if lt is None or self._lt_session is not None:
            return
        st = self.store.settings()
        base_settings: dict[str, Any] = {
            "user_agent": "CuePreloader/2.3",
            "listen_interfaces": self.listen_interfaces,
            "enable_dht": bool(self.enable_dht),
            "enable_lsd": True,
            "enable_upnp": bool(self.enable_dht),
            "enable_natpmp": bool(self.enable_dht),
            "dht_bootstrap_nodes": DHT_BOOTSTRAP_NODES if self.enable_dht else "",
            "connections_limit": 500,
            "connection_speed": 200,
            "torrent_connect_boost": 120,
            "max_out_request_queue": 1500,
            "aio_threads": 8,
            "active_downloads": 8,
            "active_seeds": 0,
            "active_limit": 12,
            "out_enc_policy": int(lt.enc_policy.pe_enabled),
            "in_enc_policy": int(lt.enc_policy.pe_enabled),
            "download_rate_limit": max(256_000, int(st["max_dl_mbps"] * 125_000)),
            "upload_rate_limit": max(32_768, int(st["max_ul_kbps"]) * 1024),
        }
        try:
            self._lt_session = lt.session(base_settings)
        except Exception:
            base_settings["listen_interfaces"] = "0.0.0.0:0"
            self._lt_session = lt.session(base_settings)

    def sync_bandwidth_limits(self) -> None:
        if self._lt_session is None:
            return
        st = self.store.settings()
        now = time.time()
        tv_recent = (now - self.last_stream_ts) < 30.0
        active_ids = set(self._jobs.keys())
        watching_unrelated_ready = tv_recent and bool(self.last_stream_item_id) and (
            self.last_stream_item_id not in active_ids
        )
        if watching_unrelated_ready:
            dl_bps = min(int(st["max_dl_mbps"] * 125_000), 4_000_000)
            ul_bps = 16_384
        else:
            dl_bps = max(256_000, int(st["max_dl_mbps"] * 125_000))
            ul_bps = max(32_768, int(st["max_ul_kbps"]) * 1024)
        try:
            self._lt_session.apply_settings(
                {"download_rate_limit": dl_bps, "upload_rate_limit": ul_bps}
            )
        except Exception:
            pass

    def get_job(self, item_id: str) -> _ActiveTorrentJob | None:
        with self._lock:
            return self._jobs.get(item_id)

    def cancel_item(self, item_id: str, *, delete_files: bool = False) -> None:
        with self._lock:
            job = self._jobs.pop(item_id, None)
            self._racing_ids.discard(item_id)
            race_th = self._race_threads.pop(item_id, None)
        if race_th is not None and race_th is not threading.current_thread():
            race_th.join(timeout=2.5)
        if not job:
            return
        job.cancelled.set()
        for proc in list(job.remux_procs.values()):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
        if self._lt_session is not None and job.handle is not None:
            try:
                if delete_files and lt is not None:
                    self._lt_session.remove_torrent(job.handle, lt.options_t.delete_files)
                else:
                    self._lt_session.remove_torrent(job.handle)
            except Exception:
                pass

    def preempt_other_jobs(self, keep_item_id: str) -> None:
        """Immediately yield bandwidth & queue from any older job when the user selects a new title."""
        with self._lock:
            for it in self.store.list_items():
                oid = it["id"]
                if oid == keep_item_id:
                    continue
                if it["status"] in ("resolving", "queued", "racing", "downloading", "streaming", "remuxing"):
                    self.cancel_item(oid)
                    self.store.update_item(
                        oid,
                        status="paused_idle",
                        standby=True,
                        speed_bps=0,
                        peers=0,
                    )

    def notify_stream_activity(self, item_id: str, ep_idx: int | None = None) -> None:
        """Called whenever Web `/watch` or Living-Room TV actively requests HLS playlist/segments."""
        self.last_stream_ts = time.time()
        self.last_stream_item_id = item_id
        job = self.get_job(item_id)
        if job and not job.cancelled.is_set():
            if job.paused_for_standby:
                job.paused_for_standby = False
                try:
                    job.handle.resume()
                except Exception:
                    pass
                self.store.update_item(item_id, standby=False, status="streaming")
                self.wake_event.set()
            if ep_idx is not None and job.metadata_ready and job.focus_ep != ep_idx:
                self.focus_episode(item_id, ep_idx, wait_playable_sec=0.0)
            return

        # If item was parked in `paused_idle` while still incomplete, automatically wake it up!
        it = self.store.get_item(item_id)
        if it and it["status"] == "paused_idle" and it.get("magnet"):
            self.preempt_other_jobs(item_id)
            self.store.update_item(item_id, status="queued", standby=False)
            self.wake_event.set()

    def _map_piece_span(self, ti: Any, file_index: int, offset: int, length: int) -> tuple[int, int]:
        if length <= 0:
            return 0, -1
        num_pieces = ti.num_pieces()
        p1 = int(ti.map_file(file_index, offset, 1).piece)
        p2 = int(ti.map_file(file_index, offset + length - 1, 1).piece)
        p1 = max(0, min(num_pieces - 1, p1))
        p2 = max(p1, min(num_pieces - 1, p2))
        return p1, p2

    def _boost_byte_window(
        self,
        handle: Any,
        ti: Any,
        file_index: int,
        offset: int,
        length: int,
        *,
        base_deadline_ms: int = 0,
        step_ms: int = 50,
    ) -> tuple[int, int]:
        p1, p2 = self._map_piece_span(ti, file_index, offset, length)
        if p2 < p1:
            return p1, p2
        for idx, p in enumerate(range(p1, p2 + 1)):
            try:
                if not handle.have_piece(p):
                    handle.piece_priority(p, 7)
                    handle.set_piece_deadline(p, base_deadline_ms + idx * step_ms)
            except Exception:
                break
        return p1, p2

    def wait_for_file_range(
        self, job: _ActiveTorrentJob, ep: _EpisodeFile, offset: int, length: int
    ) -> bool:
        if length <= 0:
            return True
        handle = job.handle
        file_path = job.raw_root / ep.rel_path
        ti = handle.torrent_file() if handle is not None else None
        if ti is None:
            return file_path.is_file() and file_path.stat().st_size >= offset + length

        p1, p2 = self._map_piece_span(ti, ep.file_index, offset, length)
        piece_len = max(16384, int(ti.piece_length()))
        ahead_pieces = max(4, READAHEAD_BYTES // piece_len)
        p_ahead = min(int(ti.num_pieces()) - 1, p2 + ahead_pieces)

        last_boost = 0.0
        while not self.stop_event.is_set() and not job.cancelled.is_set():
            try:
                have_all = all(handle.have_piece(p) for p in range(p1, p2 + 1))
            except Exception:
                return False
            if have_all:
                if file_path.is_file() and file_path.stat().st_size >= offset + length:
                    if not job.paused_for_standby:
                        try:
                            for idx, p in enumerate(range(p2 + 1, min(p_ahead + 1, p2 + 25))):
                                if not handle.have_piece(p):
                                    handle.piece_priority(p, 7)
                                    handle.set_piece_deadline(p, 350 + idx * 80)
                        except Exception:
                            pass
                    return True
                try:
                    handle.flush_cache()
                except Exception:
                    pass
                time.sleep(0.05)
                continue

            if job.paused_for_standby:
                time.sleep(0.25)
                continue

            now = time.time()
            if now - last_boost >= 1.2:
                last_boost = now
                for idx, p in enumerate(range(p1, p2 + 1)):
                    try:
                        if not handle.have_piece(p):
                            handle.piece_priority(p, 7)
                            handle.set_piece_deadline(p, idx * 40)
                    except Exception:
                        break
                for idx, p in enumerate(range(p2 + 1, min(p_ahead + 1, p2 + 20))):
                    try:
                        if not handle.have_piece(p):
                            handle.piece_priority(p, 7)
                            handle.set_piece_deadline(p, 320 + idx * 80)
                    except Exception:
                        break
            time.sleep(0.15)
        return False

    def _apply_episode_priorities(self, job: _ActiveTorrentJob) -> None:
        handle = job.handle
        ti = handle.torrent_file()
        if ti is None or not job.episodes:
            return
        num_files = ti.files().num_files()
        prios = [0] * num_files
        focus = max(0, min(len(job.episodes) - 1, job.focus_ep))
        job.focus_ep = focus
        for ep in job.episodes:
            if ep.ep_idx == focus:
                prios[ep.file_index] = 7
            elif ep.ep_idx == focus + 1:
                prios[ep.file_index] = 4
            else:
                prios[ep.file_index] = 1
        try:
            handle.prioritize_files(prios)
            handle.set_flags(lt.torrent_flags.sequential_download)
        except Exception:
            pass

        active_ep = job.episodes[focus]
        needs_tail = Path(active_ep.rel_path).suffix.lower() in _NEEDS_TAIL_MOOV_EXTS
        head_len = min(active_ep.size, max(HEADER_WARM_BYTES, 16 * 1024 * 1024))
        if head_len > 0:
            self._boost_byte_window(
                handle, ti, active_ep.file_index, 0, head_len, base_deadline_ms=0, step_ms=35
            )
        if needs_tail and active_ep.size > head_len:
            tail_len = min(active_ep.size - head_len, TAIL_WARM_BYTES)
            tail_off = active_ep.size - tail_len
            self._boost_byte_window(
                handle, ti, active_ep.file_index, tail_off, tail_len, base_deadline_ms=120, step_ms=40
            )

    def focus_episode(self, item_id: str, ep_idx: int, wait_playable_sec: float = 0.0) -> bool:
        job = self.get_job(item_id)
        if job and not job.cancelled.is_set() and job.metadata_ready:
            if any(e.ep_idx == ep_idx for e in job.episodes):
                if job.paused_for_standby:
                    job.paused_for_standby = False
                    try:
                        job.handle.resume()
                    except Exception:
                        pass
                if job.focus_ep != ep_idx:
                    job.focus_ep = ep_idx
                    self.store.update_item(item_id, focus_ep=ep_idx, standby=False)
                    self._apply_episode_priorities(job)
                self._maybe_launch_episode_remux(job, ep_idx)
                self.wake_event.set()
        if wait_playable_sec <= 0:
            return inspect_hls_playlist(self.store.hls_dir / item_id / str(ep_idx))["playable"]

        deadline = time.time() + wait_playable_sec
        while time.time() < deadline and not self.stop_event.is_set():
            info = inspect_hls_playlist(self.store.hls_dir / item_id / str(ep_idx))
            if info["playable"]:
                return True
            cur_job = self.get_job(item_id)
            if cur_job and cur_job.metadata_ready:
                self._maybe_launch_episode_remux(cur_job, ep_idx)
            time.sleep(0.35)
        return inspect_hls_playlist(self.store.hls_dir / item_id / str(ep_idx))["playable"]

    def _configure_metadata_if_ready(self, job: _ActiveTorrentJob, item: dict) -> bool:
        if job.metadata_ready:
            return True
        st = job.handle.status()
        if not st.has_metadata:
            return False
        ti = job.handle.torrent_file()
        if ti is None or not _torrent_has_streamable_video(ti):
            self.store.update_item(
                job.item_id,
                status="failed",
                speed_bps=0,
                peers=0,
                error_msg="该种子为蓝光原盘文件夹或不含可直接播放的视频文件",
            )
            self.cancel_item(job.item_id)
            return False
        fs = ti.files()
        candidates: list[tuple[int, str, int]] = []
        for fi in range(fs.num_files()):
            rel = fs.file_path(fi)
            fsize = int(fs.file_size(fi))
            if fsize > 0 and Path(rel).suffix.lower() in VIDEO_EXTS:
                candidates.append((fi, rel, fsize))

        non_sample = [c for c in candidates if not _SAMPLE_OR_EXTRA_FILE_RE.search(c[1])]
        if non_sample:
            candidates = non_sample
        max_sz = max(c[2] for c in candidates)
        if not item.get("is_tv") and max_sz >= 800 * 1024 * 1024:
            candidates = [c for c in candidates if c[2] >= int(max_sz * 0.35)]
        elif max_sz > 200 * 1024 * 1024:
            candidates = [c for c in candidates if c[2] >= 30 * 1024 * 1024]
        candidates.sort(key=lambda c: _natural_sort_key(Path(c[1])))

        episodes: list[_EpisodeFile] = []
        ep_json_list: list[dict] = []
        total_video_bytes = 0
        for idx, (fi, rel, fsize) in enumerate(candidates):
            ep_name = f"第 {idx + 1} 集" if len(candidates) > 1 else "4K 正片"
            episodes.append(
                _EpisodeFile(
                    ep_idx=idx,
                    file_index=fi,
                    rel_path=rel,
                    size=fsize,
                    name=ep_name,
                    height=int(item.get("resolution") or 2160),
                )
            )
            ep_json_list.append(
                {
                    "index": idx,
                    "name": ep_name,
                    "duration_sec": 0.0,
                    "height": int(item.get("resolution") or 2160),
                    "size_bytes": fsize,
                }
            )
            total_video_bytes += fsize

        job.episodes = episodes
        job.focus_ep = min(int(item.get("focus_ep") or 0), len(episodes) - 1)
        job.metadata_ready = True
        self._apply_episode_priorities(job)
        self.store.update_item(
            job.item_id,
            is_tv=bool(item.get("is_tv") or len(episodes) > 1),
            episode_count=len(episodes),
            episodes=ep_json_list,
            total_bytes=total_video_bytes,
        )
        return True

    def _has_header_and_tail(self, job: _ActiveTorrentJob, ep: _EpisodeFile) -> bool:
        ti = job.handle.torrent_file()
        if ti is None:
            return False
        head_len = min(ep.size, HEADER_WARM_BYTES)
        if head_len > 0:
            p1, p2 = self._map_piece_span(ti, ep.file_index, 0, head_len)
            if not all(job.handle.have_piece(p) for p in range(p1, p2 + 1)):
                return False
        needs_tail = Path(ep.rel_path).suffix.lower() in _NEEDS_TAIL_MOOV_EXTS
        if needs_tail and ep.size > head_len:
            tail_len = min(ep.size - head_len, TAIL_WARM_BYTES)
            tp1, tp2 = self._map_piece_span(ti, ep.file_index, ep.size - tail_len, tail_len)
            if not all(job.handle.have_piece(p) for p in range(tp1, tp2 + 1)):
                return False
        return True

    def _maybe_launch_episode_remux(self, job: _ActiveTorrentJob, ep_idx: int) -> None:
        if job.cancelled.is_set() or job.paused_for_quota:
            return
        if ep_idx in job.remux_done or ep_idx in job.remux_threads:
            return
        ep = next((e for e in job.episodes if e.ep_idx == ep_idx), None)
        if not ep:
            return
        ep_dir = job.hls_root / str(ep_idx)
        existing_hls = inspect_hls_playlist(ep_dir)
        if existing_hls["ended"] and existing_hls["playable"]:
            job.remux_done.add(ep_idx)
            return
        if not self._has_header_and_tail(job, ep):
            return

        if self._range_server is None:
            self._start_range_server()

        needs_seek = Path(ep.rel_path).suffix.lower() in _NEEDS_TAIL_MOOV_EXTS

        def _worker() -> None:
            stream_url = (
                f"http://127.0.0.1:{self.range_port}/raw/{self._range_secret}/{job.item_id}/{ep_idx}"
            )
            try:
                shutil.rmtree(ep_dir, ignore_errors=True)
                ep_dir.mkdir(parents=True, exist_ok=True)
                meta = _probe_media_source(stream_url, timeout=45, seekable=needs_seek)
                ep.duration_sec = meta["duration_sec"]
                ep.height = meta["height"]
                cmd = _build_fmp4_hls_ffmpeg_cmd(
                    stream_url, ep_dir, meta, event_mode=True, seekable=needs_seek
                )
                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                job.remux_procs[ep_idx] = proc
                _, stderr_txt = proc.communicate()
                if job.cancelled.is_set() or job.paused_for_quota:
                    return
                hls_info = inspect_hls_playlist(ep_dir)
                if proc.returncode == 0 and hls_info["ended"] and hls_info["playable"]:
                    job.remux_done.add(ep_idx)
                    job.remux_errors.pop(ep_idx, None)
                else:
                    job.remux_errors[ep_idx] = (stderr_txt or f"ffmpeg exit {proc.returncode}").strip()[:180]
            except Exception as exc:
                if not job.cancelled.is_set() and not job.paused_for_quota:
                    job.remux_errors[ep_idx] = str(exc)[:180]
            finally:
                job.remux_procs.pop(ep_idx, None)
                job.remux_threads.pop(ep_idx, None)
                self.wake_event.set()

        t = threading.Thread(
            target=_worker,
            daemon=True,
            name=f"remux-{job.item_id}-ep{ep_idx}",
        )
        job.remux_threads[ep_idx] = t
        t.start()

    def _create_lt_handle(self, magnet: str, save_dir: Path) -> Any:
        save_dir.mkdir(parents=True, exist_ok=True)
        atp = lt.parse_magnet_uri(magnet)
        atp.save_path = str(save_dir)
        atp.storage_mode = lt.storage_mode_t.storage_mode_sparse
        atp.flags &= ~lt.torrent_flags.auto_managed
        # IMPORTANT: libtorrent Python bindings return a value copy on `atp.trackers`; must assign `=`!
        atp.trackers = list(dict.fromkeys(list(atp.trackers) + PUBLIC_TRACKER_LIST))
        handle = self._lt_session.add_torrent(atp)
        handle.set_flags(lt.torrent_flags.sequential_download)
        handle.resume()
        return handle

    def _start_or_race_torrent_job(self, item: dict) -> None:
        if self._lt_session is None:
            self._start_libtorrent()
        if self._lt_session is None:
            self.store.update_item(item["id"], status="failed", error_msg="libtorrent 引擎不可用")
            return

        cands: list[dict] = list(item.get("candidates") or [])
        if not cands and item.get("magnet"):
            cands = [
                {
                    "magnet": item["magnet"],
                    "info_hash": item.get("info_hash") or "",
                    "release_name": item.get("release_name") or item["title"],
                    "resolution": int(item.get("resolution") or 2160),
                    "total_bytes": int(item.get("total_bytes") or 0),
                }
            ]
        cands = cands[:5]
        if not cands:
            self.store.update_item(item["id"], status="failed", error_msg="没有可用的磁力链接")
            return

        # Fast path when there is only 1 candidate magnet
        if len(cands) == 1:
            raw_root = self.store.raw_dir / item["id"]
            hls_root = self.store.hls_dir / item["id"]
            hls_root.mkdir(parents=True, exist_ok=True)
            handle = self._create_lt_handle(cands[0]["magnet"], raw_root)
            job = _ActiveTorrentJob(
                item_id=item["id"],
                handle=handle,
                raw_root=raw_root,
                hls_root=hls_root,
                focus_ep=int(item.get("focus_ep") or 0),
                last_accounted_bytes=int(item.get("downloaded_bytes") or 0),
            )
            with self._lock:
                self._jobs[item["id"]] = job
            self.store.update_item(
                item["id"],
                status="downloading",
                standby=False,
                magnet=cands[0]["magnet"],
                release_name=cands[0]["release_name"],
                error_msg="",
            )
            return

        # Multi-Torrent Swarm Race (`并发赛马择优`): probe all candidates simultaneously in background
        item_id = item["id"]
        with self._lock:
            if item_id in self._racing_ids or item_id in self._jobs:
                return
            self._racing_ids.add(item_id)

        self.store.update_item(
            item_id,
            status="racing",
            standby=False,
            speed_bps=0,
            peers=0,
            release_name=f"正在并发测速 {len(cands)} 条 4K 种子择优…",
            error_msg="",
        )

        def _race_worker() -> None:
            lt_sess = self._lt_session
            racers: list[tuple[int, dict, Path, Any]] = []
            disqualified: set[int] = set()
            try:
                if lt_sess is None:
                    return
                for idx, c in enumerate(cands):
                    if self.stop_event.is_set():
                        return
                    r_dir = self.store.raw_dir / f"{item_id}_r{idx}"
                    shutil.rmtree(r_dir, ignore_errors=True)
                    h = self._create_lt_handle(c["magnet"], r_dir)
                    racers.append((idx, c, r_dir, h))

                t_start = time.time()
                winner_idx: int | None = None
                while not self.stop_event.is_set():
                    with self._lock:
                        still_racing = item_id in self._racing_ids
                    if not still_racing or not self.store.get_item(item_id):
                        return

                    elapsed = time.time() - t_start
                    best_rate = 0
                    max_peers = 0
                    best_done = 0
                    any_connecting = False

                    for idx, c, _r_dir, h in racers:
                        if idx in disqualified:
                            continue
                        try:
                            if not h.is_valid():
                                disqualified.add(idx)
                                continue
                            st = h.status()
                        except Exception:
                            disqualified.add(idx)
                            continue
                        if st.has_metadata:
                            try:
                                tf = h.torrent_file()
                            except Exception:
                                tf = None
                            if not _torrent_has_streamable_video(tf):
                                disqualified.add(idx)
                                try:
                                    lt_sess.remove_torrent(h, lt.options_t.delete_files)
                                except Exception:
                                    pass
                                continue
                        rate = int(st.download_rate or 0)
                        peers = int(st.num_peers or 0)
                        done = int(st.total_wanted_done or st.total_done or 0)
                        best_rate = max(best_rate, rate)
                        max_peers = max(max_peers, peers)
                        best_done = max(best_done, done)
                        if peers > 0 or int(st.list_peers or 0) > 5:
                            any_connecting = True

                        # Early win: valid metadata + blazing throughput (>= 2.5 MB/s or >= 12 MB downloaded)
                        if (
                            elapsed >= 4.0
                            and st.has_metadata
                            and int(c.get("resolution") or 0) >= 2160
                            and (rate >= 2_500_000 or done >= 12 * 1024 * 1024)
                        ):
                            winner_idx = idx
                            break

                    self.store.update_item(item_id, speed_bps=best_rate, peers=max_peers)
                    if winner_idx is not None:
                        break
                    max_window = 11.0 if any_connecting else 8.0
                    if elapsed >= max_window:
                        break
                    time.sleep(0.5)

                if self.stop_event.is_set():
                    return

                # Rank surviving racers by actual measured swarm health
                valid_racers = [r for r in racers if r[0] not in disqualified]
                if not valid_racers:
                    self.store.update_item(
                        item_id,
                        status="failed",
                        speed_bps=0,
                        peers=0,
                        error_msg="候选种子均为不可直播的原盘目录，请改用在线即播",
                    )
                    return

                if winner_idx is None:
                    def _racer_rank(entry: tuple[int, dict, Path, Any]) -> tuple:
                        _i, c, _d, h = entry
                        try:
                            if not h.is_valid():
                                return (-1, 0, 0, 0, 0)
                            st = h.status()
                        except Exception:
                            return (-1, 0, 0, 0, 0)
                        has_meta = int(bool(st.has_metadata))
                        is_4k = int(int(c.get("resolution") or 0) >= 2160)
                        rate = int(st.download_rate or 0)
                        c_bytes = int(c.get("total_bytes") or 0)
                        if has_meta and c_bytes <= 0:
                            try:
                                tf = h.torrent_file()
                                if tf is not None:
                                    c_bytes = int(tf.total_size())
                            except Exception:
                                pass
                        # Avoid locking onto a giant >55GB REMUX unless it actually sustains >= 4 MB/s
                        viable_size = 1 if (c_bytes <= 0 or c_bytes <= 55 * 1024**3 or rate >= 4_000_000) else 0
                        score_bytes = int(st.total_wanted_done or 0) + rate * 3
                        swarm = int(st.num_seeds or 0) * 15 + int(st.num_peers or 0) * 4 + min(30, int(st.list_peers or 0))
                        return (has_meta, is_4k if (has_meta or swarm > 0) else 0, viable_size, score_bytes, swarm)

                    valid_racers.sort(key=_racer_rank, reverse=True)
                    winner_idx = valid_racers[0][0]

                win_entry = next(r for r in racers if r[0] == winner_idx)
                _, win_cand, win_dir, win_handle = win_entry

                # Discard all losing handles immediately so zero extra bandwidth or disk is used
                for idx, _c, r_dir, h in racers:
                    if idx == winner_idx:
                        continue
                    if idx not in disqualified:
                        try:
                            lt_sess.remove_torrent(h, lt.options_t.delete_files)
                        except Exception:
                            pass
                    shutil.rmtree(r_dir, ignore_errors=True)
                racers.clear()

                with self._lock:
                    if self.stop_event.is_set() or item_id not in self._racing_ids or not self.store.get_item(item_id):
                        try:
                            lt_sess.remove_torrent(win_handle, lt.options_t.delete_files)
                        except Exception:
                            pass
                        shutil.rmtree(win_dir, ignore_errors=True)
                        return
                    self._racing_ids.discard(item_id)
                    hls_root = self.store.hls_dir / item_id
                    hls_root.mkdir(parents=True, exist_ok=True)
                    win_st = win_handle.status()
                    init_done = int(win_st.total_wanted_done or win_st.total_done or 0)
                    if init_done > 0:
                        self.store.record_traffic(init_done)
                    job = _ActiveTorrentJob(
                        item_id=item_id,
                        handle=win_handle,
                        raw_root=win_dir,
                        hls_root=hls_root,
                        focus_ep=int(item.get("focus_ep") or 0),
                        last_accounted_bytes=init_done,
                    )
                    self._jobs[item_id] = job

                _, win_hash = normalize_magnet(win_cand["magnet"])
                self.store.update_item(
                    item_id,
                    status="downloading",
                    magnet=win_cand["magnet"],
                    info_hash=win_hash,
                    release_name=win_cand["release_name"],
                    resolution=int(win_cand.get("resolution") or 2160),
                    total_bytes=max(int(win_cand.get("total_bytes") or 0), init_done),
                    downloaded_bytes=init_done,
                    speed_bps=int(win_st.download_rate or 0),
                    peers=int(win_st.num_peers or 0),
                    error_msg="",
                )
            finally:
                with self._lock:
                    self._racing_ids.discard(item_id)
                    self._race_threads.pop(item_id, None)
                for idx, _c, r_dir, h in racers:
                    if idx not in disqualified and lt_sess is not None:
                        try:
                            lt_sess.remove_torrent(h, lt.options_t.delete_files)
                        except Exception:
                            pass
                    shutil.rmtree(r_dir, ignore_errors=True)
                self.wake_event.set()

        race_th = threading.Thread(target=_race_worker, daemon=True, name=f"race-{item_id}")
        with self._lock:
            self._race_threads[item_id] = race_th
        race_th.start()

    def resolve_missing_magnets(self) -> None:
        gw = GatewaySource({"url": self.gateway_url, "token": ""})
        for it in self.store.list_items():
            if self.stop_event.is_set():
                return
            if it["status"] != "resolving":
                continue
            try:
                raw_candidates = gw.search(it["title"])
                ranked = rank_streamable_candidates(
                    it["title"], it.get("year"), raw_candidates, is_tv=bool(it.get("is_tv")), limit=5
                )
                if not ranked:
                    self.store.update_item(
                        it["id"],
                        status="failed",
                        error_msg="暂未检索到可直接流化的 4K/高清正片（已自动排除原盘目录与衍生纪录片）",
                    )
                    continue
                resolved_cands: list[dict] = []
                for rc in ranked:
                    try:
                        mag = rc.get("magnet") or gw.resolve(rc)
                        norm_mag, info_hash = normalize_magnet(mag)
                        resolved_cands.append(
                            {
                                "magnet": norm_mag,
                                "info_hash": info_hash,
                                "release_name": rc.get("name") or it["title"],
                                "resolution": _extract_resolution(rc) or 2160,
                                "total_bytes": _extract_size_bytes(rc),
                            }
                        )
                    except Exception:
                        continue
                if not resolved_cands:
                    self.store.update_item(it["id"], status="failed", error_msg="种子磁力解析失败")
                    continue
                top = resolved_cands[0]
                self.store.update_item(
                    it["id"],
                    magnet=top["magnet"],
                    info_hash=top["info_hash"],
                    release_name=top["release_name"],
                    resolution=top["resolution"],
                    total_bytes=top["total_bytes"],
                    candidates=resolved_cands,
                    status="queued",
                    error_msg="",
                )
            except Exception as exc:
                self.store.update_item(it["id"], status="failed", error_msg=str(exc)[:200])

    def _ensure_storage_headroom(self, needed_bytes: int) -> None:
        usage = self.store.traffic_usage()
        cap = usage["max_storage_bytes"]
        cur = usage["storage_bytes"]
        if cur + max(needed_bytes, 4 * 1024**3) <= cap:
            return
        candidates = [
            it
            for it in self.store.list_items()
            if it["status"] in ("ready", "paused_idle") and not it["favorite"]
        ]
        candidates.sort(key=lambda x: float(x.get("last_watched_at") or x.get("ready_at") or x["created_at"]))
        for cand in candidates:
            self.store.remove_item_files_and_row(cand["id"], mark_rotated=True)
            cur -= int(cand.get("storage_bytes") or 0)
            if cur + max(needed_bytes, 4 * 1024**3) <= cap:
                break

    def _poll_active_jobs(self) -> None:
        with self._lock:
            jobs = list(self._jobs.values())

        now = time.time()
        for job in jobs:
            if job.cancelled.is_set():
                continue
            item = self.store.get_item(job.item_id)
            if not item:
                self.cancel_item(job.item_id)
                continue

            st = job.handle.status()
            if st.errc and st.errc.value() != 0:
                self.store.update_item(
                    job.item_id,
                    status="failed",
                    speed_bps=0,
                    peers=0,
                    error_msg=f"种子下载错误: {st.errc.message()[:160]}",
                )
                self.cancel_item(job.item_id)
                continue

            done_bytes = int(st.total_wanted_done or st.total_done or 0)
            total_bytes = max(int(st.total_wanted or 0), int(item.get("total_bytes") or 0), done_bytes)
            if done_bytes > job.last_accounted_bytes:
                self.store.record_traffic(done_bytes - job.last_accounted_bytes)
                job.last_accounted_bytes = done_bytes

            if not self._configure_metadata_if_ready(job, item):
                if not job.paused_for_quota:
                    self.store.update_item(
                        job.item_id,
                        downloaded_bytes=max(done_bytes, int(item.get("downloaded_bytes") or 0)),
                        total_bytes=total_bytes,
                        speed_bps=int(st.download_rate or 0),
                        peers=int(st.num_peers or 0),
                    )
                continue

            ordered_eps = [job.focus_ep] + [
                e.ep_idx for e in job.episodes if e.ep_idx != job.focus_ep
            ]
            for ep_idx in ordered_eps:
                if ep_idx in job.remux_done:
                    continue
                if not job.remux_threads:
                    if job.focus_ep != ep_idx and job.focus_ep in job.remux_done:
                        job.focus_ep = ep_idx
                        self._apply_episode_priorities(job)
                    self._maybe_launch_episode_remux(job, ep_idx)
                break

            total_hls_bytes = 0
            focus_buffered = 0.0
            any_playable = False
            best_height = int(item.get("resolution") or 2160)
            ep_json_list = []
            for ep in job.episodes:
                h_info = inspect_hls_playlist(job.hls_root / str(ep.ep_idx))
                total_hls_bytes += h_info["storage_bytes"]
                if h_info["playable"]:
                    any_playable = True
                if ep.ep_idx == job.focus_ep or (focus_buffered <= 0 and h_info["buffered_secs"] > 0):
                    focus_buffered = max(focus_buffered, h_info["buffered_secs"])
                best_height = max(best_height, ep.height)
                ep_json_list.append(
                    {
                        "index": ep.ep_idx,
                        "name": ep.name,
                        "duration_sec": ep.duration_sec or round(h_info["buffered_secs"], 1),
                        "height": ep.height,
                        "playable": h_info["playable"],
                        "buffered_secs": h_info["buffered_secs"],
                    }
                )

            all_remuxed = len(job.episodes) > 0 and all(
                e.ep_idx in job.remux_done for e in job.episodes
            )
            if all_remuxed:
                if self._lt_session is not None:
                    try:
                        self._lt_session.remove_torrent(job.handle)
                    except Exception:
                        pass
                with self._lock:
                    self._jobs.pop(job.item_id, None)
                self.store._cleanup_item_raw_dirs(job.item_id)
                self.store.update_item(
                    job.item_id,
                    status="ready",
                    standby=False,
                    downloaded_bytes=max(total_bytes, done_bytes),
                    total_bytes=max(total_bytes, done_bytes),
                    speed_bps=0,
                    peers=0,
                    resolution=best_height,
                    episode_count=len(ep_json_list),
                    episodes=ep_json_list,
                    storage_bytes=total_hls_bytes,
                    buffered_secs=focus_buffered,
                    ready_at=now,
                    error_msg="",
                )
                continue

            if job.remux_errors and not job.remux_threads and st.is_seeding:
                first_err = next(iter(job.remux_errors.values()))
                self.store.update_item(
                    job.item_id,
                    status="failed",
                    speed_bps=0,
                    peers=0,
                    error_msg=f"4K 流式封装失败: {first_err}",
                )
                self.cancel_item(job.item_id)
                continue

            if job.paused_for_quota:
                continue

            # Confirm-to-Watch Standby Gate:
            # If user did NOT ask for full offline download (`full_preload=False`), pause torrent at 0 KB/s
            # once opening ~75s buffer is ready until viewer actually opens playback (or 3m after closing player)!
            actively_watching = (
                self.last_stream_item_id == job.item_id
                and (now - self.last_stream_ts) < STREAM_ACTIVE_WINDOW_SECS
            )
            should_standby = (
                not item.get("full_preload")
                and any_playable
                and focus_buffered >= STANDBY_BUFFER_SECS
                and not actively_watching
            )
            if should_standby and not job.paused_for_standby:
                job.paused_for_standby = True
                try:
                    job.handle.pause()
                except Exception:
                    pass
            elif not should_standby and job.paused_for_standby:
                job.paused_for_standby = False
                try:
                    job.handle.resume()
                except Exception:
                    pass

            is_standby = job.paused_for_standby
            next_status = "streaming" if any_playable else ("remuxing" if st.is_seeding else "downloading")
            self.store.update_item(
                job.item_id,
                status=next_status,
                standby=is_standby,
                downloaded_bytes=max(done_bytes, int(item.get("downloaded_bytes") or 0)),
                total_bytes=total_bytes,
                speed_bps=0 if (st.is_seeding or is_standby) else int(st.download_rate or 0),
                peers=0 if (st.is_seeding or is_standby) else int(st.num_peers or 0),
                resolution=best_height,
                episodes=ep_json_list,
                storage_bytes=total_hls_bytes,
                buffered_secs=focus_buffered,
            )

    def tick(self) -> None:
        self.resolve_missing_magnets()
        self.sync_bandwidth_limits()

        now = time.time()
        if now - self._last_rotate_check >= 1800:
            self._last_rotate_check = now
            self.store.evict_stale_items(manual_rotate=False, now_ts=now)

        self._poll_active_jobs()

        usage = self.store.traffic_usage()
        items = self.store.list_items()
        if usage["quota_reached"]:
            for it in items:
                if it["status"] in ("downloading", "streaming") and not it["force_quota"]:
                    job = self.get_job(it["id"])
                    if job and not job.paused_for_quota:
                        job.paused_for_quota = True
                        try:
                            job.handle.pause()
                        except Exception:
                            pass
                        for proc in list(job.remux_procs.values()):
                            if proc.poll() is None:
                                proc.terminate()
                    self.store.update_item(
                        it["id"],
                        status="paused_quota",
                        speed_bps=0,
                        peers=0,
                        error_msg=usage["quota_reason"],
                    )

        for it in items:
            if it["status"] == "paused_quota" and (it["force_quota"] or not usage["quota_reached"]):
                job = self.get_job(it["id"])
                if job:
                    job.paused_for_quota = False
                    try:
                        job.handle.resume()
                    except Exception:
                        pass
                    resumed_state = "streaming" if it.get("playable") else "downloading"
                    self.store.update_item(it["id"], status=resumed_state, error_msg="")
                    return

        with self._lock:
            active_busy = [
                it
                for it in self.store.list_items()
                if it["status"] in ("racing", "downloading", "remuxing")
                or (it["status"] == "streaming" and not it.get("standby"))
            ]
            if active_busy:
                return

            waiting = [
                it
                for it in self.store.list_items()
                if it["status"] in ("paused_quota", "queued")
                and (it.get("magnet") or it.get("candidates"))
                and (it["force_quota"] or not usage["quota_reached"])
            ]
            waiting.sort(key=lambda x: -float(x["created_at"]))
            if not waiting:
                return

            nxt = waiting[0]
            self.preempt_other_jobs(nxt["id"])
            self._ensure_storage_headroom(int(nxt.get("total_bytes") or 0))
            try:
                self._start_or_race_torrent_job(nxt)
            except Exception as exc:
                self.store.update_item(nxt["id"], status="failed", error_msg=f"启动下载失败: {str(exc)[:150]}")

    def _loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.tick()
            except Exception:
                pass
            wait_sec = 1.2 if (self._jobs or self._racing_ids) else 4.5
            self.wake_event.wait(timeout=wait_sec)
            self.wake_event.clear()


class FavoriteBody(BaseModel):
    model_config = ConfigDict(extra="ignore")
    title: str = Field(min_length=1, max_length=200)
    is_tv: bool = False
    year: int | None = None
    cover: str = ""
    douban_id: str = ""
    magnet: str = ""
    release_name: str = ""
    resolution: int = 2160
    total_bytes: int = 0
    favorite: bool = True
    force_quota: bool = False
    full_preload: bool = False
    preempt: bool = True
    switch_release: bool = False
    candidates: list[dict] = Field(default_factory=list)


class SettingsBody(BaseModel):
    model_config = ConfigDict(extra="ignore")
    daily_limit_gb: float | None = Field(default=None, ge=1.0, le=2000.0)
    weekly_limit_gb: float | None = Field(default=None, ge=2.0, le=10000.0)
    max_storage_gb: float | None = Field(default=None, ge=10.0, le=8000.0)
    max_dl_mbps: float | None = Field(default=None, ge=2.0, le=2000.0)
    max_ul_kbps: int | None = Field(default=None, ge=16, le=50000)
    stale_days: int | None = Field(default=None, ge=1, le=180)
    auto_preload: bool | None = None


class ItemActionBody(BaseModel):
    model_config = ConfigDict(extra="ignore")
    action: Literal["force", "favorite", "unfavorite", "focus_episode", "watch_now", "full_preload", "pause"]
    episode_index: int = 0


def create_preloader_app(
    directory: str | Path | None = None,
    *,
    api_token: str | None = None,
    media_secret: str | None = None,
    start_daemons: bool = True,
    enable_dht: bool = True,
    listen_interfaces: str = "0.0.0.0:51413",
) -> FastAPI:
    data_dir = Path(directory or os.environ.get("CUE_PRELOAD_DATA", "/data/cue-preload"))
    tok = (api_token if api_token is not None else os.environ.get("CUE_PRELOAD_TOKEN", "")).strip()
    m_secret = (
        media_secret
        if media_secret is not None
        else (os.environ.get("CUE_MEDIA_SECRET") or tok or "cue-local-lan-media")
    ).strip()

    store = PreloadStore(data_dir)
    mgr = PreloadManager(
        store,
        start_daemons=start_daemons,
        enable_dht=enable_dht,
        listen_interfaces=listen_interfaces,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        mgr.start()
        yield
        mgr.stop()

    app = FastAPI(title="Cue 4K Preloader", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.store = store
    app.state.manager = mgr
    app.state.media_secret = m_secret

    def _require_token(request: Request) -> None:
        if not tok:
            return
        cand = (request.headers.get("x-preload-token") or "").strip()
        if not cand:
            auth = (request.headers.get("authorization") or "").strip()
            if auth[:7].lower() == "bearer ":
                cand = auth[7:].strip()
        if not cand or not hmac.compare_digest(cand.encode("utf-8"), tok.encode("utf-8")):
            raise HTTPException(status_code=401, detail="未授权的预载服务请求")

    @app.get("/healthz")
    def healthz():
        return {
            "ok": True,
            "service": "cue-preloader",
            "engine": "libtorrent" if lt is not None else "unavailable",
        }

    @app.get("/api/preload/state")
    def get_state(request: Request):
        _require_token(request)
        return {
            "settings": store.settings(),
            "usage": store.traffic_usage(),
            "tv_streaming_active": (time.time() - mgr.last_stream_ts) < 30.0,
            "items": store.list_items(),
            "curated_pool": CURATED_4K_POOL,
        }

    @app.post("/api/preload/settings")
    def update_settings(body: SettingsBody, request: Request):
        _require_token(request)
        saved = store.save_settings(body.model_dump(exclude_none=True))
        mgr.sync_bandwidth_limits()
        mgr.wake_event.set()
        return {"settings": saved, "usage": store.traffic_usage()}

    @app.post("/api/preload/favorite")
    def add_favorite(body: FavoriteBody, request: Request):
        _require_token(request)
        if body.switch_release:
            tnorm = normalize(body.title.strip())
            for old in store.list_items():
                if old["title_norm"] == tnorm:
                    mgr.cancel_item(old["id"], delete_files=True)
        try:
            item = store.upsert_item(
                title=body.title,
                is_tv=body.is_tv,
                year=body.year,
                cover=body.cover,
                douban_id=body.douban_id,
                magnet=body.magnet,
                release_name=body.release_name,
                resolution=body.resolution,
                total_bytes=body.total_bytes,
                favorite=body.favorite,
                force_quota=body.force_quota,
                full_preload=body.full_preload,
                switch_release=body.switch_release,
                candidates=body.candidates,
            )
        except ValueError as exc:
            return JSONResponse({"detail": str(exc)}, status_code=400)
        if body.preempt:
            mgr.preempt_other_jobs(item["id"])
        mgr.wake_event.set()
        return {"item": store.get_item(item["id"]) or item, "usage": store.traffic_usage()}

    @app.post("/api/preload/items/{item_id}/action")
    def item_action(item_id: str, body: ItemActionBody, request: Request):
        _require_token(request)
        it = store.get_item(item_id)
        if not it:
            raise HTTPException(status_code=404, detail="预载条目不存在")
        if body.action == "force":
            next_st = it["status"]
            job = mgr.get_job(item_id)
            if it["status"] in ("paused_quota", "paused_idle"):
                mgr.preempt_other_jobs(item_id)
                if job:
                    job.paused_for_quota = False
                    job.paused_for_standby = False
                    try:
                        job.handle.resume()
                    except Exception:
                        pass
                    next_st = "streaming" if it.get("playable") else "downloading"
                else:
                    next_st = "queued"
            updated = store.update_item(item_id, force_quota=True, standby=False, status=next_st, error_msg="")
        elif body.action == "watch_now":
            mgr.preempt_other_jobs(item_id)
            mgr.notify_stream_activity(item_id, ep_idx=max(0, int(body.episode_index)))
            updated = store.get_item(item_id)
        elif body.action == "full_preload":
            mgr.preempt_other_jobs(item_id)
            next_st = "queued" if it["status"] == "paused_idle" else it["status"]
            updated = store.update_item(item_id, full_preload=True, standby=False, status=next_st)
            job = mgr.get_job(item_id)
            if job and job.paused_for_standby:
                job.paused_for_standby = False
                try:
                    job.handle.resume()
                except Exception:
                    pass
        elif body.action == "pause":
            mgr.cancel_item(item_id)
            updated = store.update_item(item_id, status="paused_idle", standby=True, speed_bps=0, peers=0)
        elif body.action == "focus_episode":
            ep_i = max(0, int(body.episode_index))
            mgr.notify_stream_activity(item_id, ep_idx=ep_i)
            updated = store.get_item(item_id)
        elif body.action == "favorite":
            updated = store.update_item(item_id, favorite=True)
        else:
            updated = store.update_item(item_id, favorite=False)
        mgr.wake_event.set()
        return {"item": updated}

    @app.delete("/api/preload/items/{item_id}")
    def delete_item(item_id: str, request: Request):
        _require_token(request)
        mgr.cancel_item(item_id, delete_files=True)
        store.remove_item_files_and_row(item_id, mark_rotated=False)
        mgr.wake_event.set()
        return {"ok": True}

    @app.post("/api/preload/rotate")
    def rotate_batch(request: Request):
        """Clean unwatched/non-favorite idle cache items without auto-queueing unwanted downloads."""
        _require_token(request)
        evicted = store.evict_stale_items(manual_rotate=True)
        for it in store.list_items():
            if not it["favorite"] and it["status"] == "paused_idle":
                mgr.cancel_item(it["id"], delete_files=True)
                if store.remove_item_files_and_row(it["id"], mark_rotated=False):
                    evicted.append(it["title"])
        return {"evicted": evicted, "added": [], "items": store.list_items()}

    @app.get("/api/preload/vod")
    def apple_cms_vod(request: Request, ac: str = "videolist", wd: str = "", ids: str = ""):
        """Apple CMS compatible JSON feed of playable (`streaming` / `paused_idle` / `ready`) 4K items."""
        _require_token(request)
        playable_items = [it for it in store.list_items() if it.get("playable")]

        if ids.strip():
            wanted = {x.strip() for x in ids.split(",") if x.strip()}
            matched = [it for it in playable_items if it["id"] in wanted]
            for it in matched:
                store.mark_watched(it["id"])
                mgr.notify_stream_activity(it["id"])
        elif wd.strip():
            q_norm = normalize(wd.strip())
            matched = [
                it
                for it in playable_items
                if q_norm in it["title_norm"] or it["title_norm"] in q_norm
            ]
        else:
            matched = playable_items

        vod_list = []
        for it in matched:
            eps = it.get("episodes") or [{"index": 0, "name": "4K 正片"}]
            play_pairs = [
                f"{ep.get('name') or f'第{i+1}集'}$__CUE_HLS__/{it['id']}/{ep.get('index', i)}/index.m3u8"
                for i, ep in enumerate(eps)
            ]
            is_4k = int(it.get("resolution") or 0) >= 2160
            if it["status"] != "ready":
                buf_min = max(1, int(round(float(it.get("buffered_secs") or 0) / 60.0)))
                res_prefix = "4K 边下边看" if is_4k else "高清边下边看"
                remarks = f"{res_prefix} · 已缓冲{buf_min}分钟 ({it['progress']}%)"
            else:
                res_prefix = "4K 原盘预载" if is_4k else "高清预载"
                remarks = f"{res_prefix} · 局域网秒播"
            vod_list.append(
                {
                    "vod_id": it["id"],
                    "vod_name": it["title"],
                    "type_name": "4K剧集" if it["is_tv"] else "4K电影",
                    "vod_pic": it.get("cover") or "",
                    "vod_year": str(it["year"] or ""),
                    "vod_remarks": remarks,
                    "vod_content": it.get("release_name") or it["title"],
                    "vod_play_from": "Cue4K",
                    "vod_play_url": "#".join(play_pairs),
                }
            )
        return {
            "code": 1,
            "msg": "数据列表",
            "page": 1,
            "pagecount": 1,
            "limit": "50",
            "total": len(vod_list),
            "list": vod_list,
        }

    def _safe_hls_file(item_id: str, ep_idx: int, filename: str) -> Path:
        if not re.fullmatch(r"pl_[a-f0-9]{12}", item_id):
            raise HTTPException(status_code=404, detail="Not found")
        if ep_idx < 0 or ep_idx > 2000:
            raise HTTPException(status_code=404, detail="Not found")
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,80}", filename) or ".." in filename:
            raise HTTPException(status_code=404, detail="Not found")
        target = (store.hls_dir / item_id / str(ep_idx) / filename).resolve()
        root = store.hls_dir.resolve()
        if not str(target).startswith(str(root) + os.sep):
            raise HTTPException(status_code=404, detail="Not found")
        if not target.is_file() and filename == "index.m3u8":
            mgr.notify_stream_activity(item_id, ep_idx=ep_idx)
            mgr.focus_episode(item_id, ep_idx, wait_playable_sec=20.0)
        if not target.is_file():
            raise HTTPException(status_code=404, detail="Not found")
        return target

    def _serve_hls_path(item_id: str, ep_idx: int, path: Path, filename: str, cors: bool = False) -> Response:
        mgr.notify_stream_activity(item_id, ep_idx=ep_idx)
        headers: dict[str, str] = {}
        if cors:
            headers["Access-Control-Allow-Origin"] = "*"
        if filename.endswith(".m3u8"):
            raw_text = path.read_text(encoding="utf-8", errors="ignore")
            patched = prepare_hls_playlist_text(raw_text)
            headers["Cache-Control"] = "no-store"
            return Response(
                content=patched,
                media_type="application/vnd.apple.mpegurl; charset=utf-8",
                headers=headers,
            )
        headers["Cache-Control"] = "private, max-age=3600"
        mtype = "video/mp4" if filename.endswith((".mp4", ".m4s")) else "video/mp2t"
        return FileResponse(path, media_type=mtype, headers=headers)

    @app.get("/api/preload/hls/{item_id}/{ep_idx}/{filename}")
    def internal_hls_file(item_id: str, ep_idx: int, filename: str, request: Request):
        _require_token(request)
        path = _safe_hls_file(item_id, ep_idx, filename)
        store.mark_watched(item_id)
        return _serve_hls_path(item_id, ep_idx, path, filename, cors=False)

    @app.get("/hls/{sig}/{exp}/{item_id}/{ep_idx}/{filename}")
    def lan_direct_hls_file(sig: str, exp: int, item_id: str, ep_idx: int, filename: str):
        if not verify_hls_access(m_secret, sig, item_id, ep_idx, exp):
            raise HTTPException(status_code=403, detail="播放签名已过期")
        path = _safe_hls_file(item_id, ep_idx, filename)
        return _serve_hls_path(item_id, ep_idx, path, filename, cors=True)

    return app


def main() -> None:
    import uvicorn

    host = os.environ.get("CUE_PRELOAD_HOST", "0.0.0.0")
    port = int(os.environ.get("CUE_PRELOAD_PORT", "8768"))
    uvicorn.run(create_preloader_app(), host=host, port=port, workers=1)


if __name__ == "__main__":
    main()
