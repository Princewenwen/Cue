"""Quota-guarded 4K Sequential Streaming (`边下边看` / Super Read-Ahead) & fMP4-HLS Service.

Runs on the home LAN server (`192.168.1.227`) to sequentially stream and pre-download
4K movies and TV series within strict daily/weekly broadband quotas (100 GB/day, 500 GB/week).
Uses `libtorrent` piece-deadline prioritization + an internal piece-aware HTTP 206 Range server +
progressive lossless `ffmpeg` (`-c:v copy`) EVENT-HLS fMP4 remuxing so both the unmodified
Minimal TV Android app and Web browser can start watching 4K within ~15-30 seconds of buffering
while `libtorrent` downloads ahead (`超前加载`), with zero seeding upload hog.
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

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field

from .connectors import (
    GatewaySource,
    _extract_resolution,
    _extract_size_bytes,
    _is_raw_disc,
    choose_candidate,
    normalize,
)
from .core import normalize_magnet
from .engine import DEFAULT_PUBLIC_GATEWAY

try:
    import libtorrent as lt
except ImportError:  # pragma: no cover
    lt = None  # type: ignore[assignment]

VIDEO_EXTS = {".mkv", ".mp4", ".m4v", ".ts", ".m2ts", ".mov", ".webm", ".avi"}

HEADER_WARM_BYTES = 16 * 1024 * 1024  # First 16 MB (EBML / tracks / faststart moov + opening frames)
TAIL_WARM_BYTES = 4 * 1024 * 1024  # Last 4 MB (MKV Cues / MP4 trailing moov)
READAHEAD_BYTES = 64 * 1024 * 1024  # 64 MB sliding super read-ahead ahead of ffmpeg cursor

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
    {"title": "鱿鱼游戏 第二季", "year": 2024, "is_tv": True, "rating": "6.4", "douban_id": "35651345", "cover": "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p2915730990.jpg"},
    {"title": "幕府将军", "year": 2024, "is_tv": True, "rating": "8.4", "douban_id": "30291829", "cover": "https://img9.doubanio.com/view/photo/m_ratio_poster/public/p2903864175.jpg"},
    {"title": "英雄联盟：双城之战 第二季", "year": 2024, "is_tv": True, "rating": "9.1", "douban_id": "35675601", "cover": "https://img3.doubanio.com/view/photo/m_ratio_poster/public/p2914084693.jpg"},
]

PUBLIC_TRACKER_LIST = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce",
    "http://tracker.opentrackr.org:1337/announce",
]
PUBLIC_TRACKERS = ",".join(PUBLIC_TRACKER_LIST)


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


def choose_streamable_4k_candidate(
    title: str,
    year: int | None,
    candidates: list[dict],
    max_bytes: int = 85 * 1024**3,
) -> dict | None:
    """Select best streamable 4K/1080P release, filtering out raw BDMV/ISO discs and oversized packs."""
    streamable = []
    fast_streamable = []
    for c in candidates:
        name = f"{c.get('name', '')} {c.get('title', '')}"
        if _is_raw_disc(name):
            continue
        sz = _extract_size_bytes(c)
        if sz > max_bytes:
            continue
        streamable.append(c)
        # Prefer 8-48 GB WEB-DL / BluRay encodes when 4K is available for fastest initial peering
        if sz <= 48 * 1024**3:
            fast_streamable.append(c)
    fast_4k = [c for c in fast_streamable if (_extract_resolution(c) or 0) >= 2160]
    pool = fast_4k or streamable or candidates
    picked = choose_candidate(title, year, pool)
    if picked and _is_raw_disc(f"{picked.get('name', '')} {picked.get('title', '')}"):
        return None
    return picked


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
        "max_ul_kbps": "64",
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
                "SELECT COALESCE(SUM(storage_bytes), 0) AS used FROM preload_items WHERE status IN ('ready', 'streaming')"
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
        d["buffered_secs"] = round(float(d.get("buffered_secs") or 0.0), 1)
        d["peers"] = int(d.get("peers") or 0)
        d["focus_ep"] = int(d.get("focus_ep") or 0)
        try:
            d["episodes"] = json.loads(d.pop("episodes_json", "[]") or "[]")
        except Exception:
            d["episodes"] = []
        tot = int(d.get("total_bytes") or 0)
        dl = int(d.get("downloaded_bytes") or 0)
        if d["status"] == "ready":
            d["progress"] = 100.0
        elif tot > 0:
            d["progress"] = round(min(99.9, (dl * 100.0) / tot), 1)
        else:
            d["progress"] = 0.0
        d["playable"] = d["status"] in ("streaming", "ready") and int(d.get("episode_count") or 0) > 0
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
                    "WHEN 'streaming' THEN 0 "
                    "WHEN 'ready' THEN 1 "
                    "WHEN 'downloading' THEN 2 "
                    "WHEN 'remuxing' THEN 3 "
                    "ELSE 4 END, "
                    "favorite DESC, created_at DESC"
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
    ) -> dict:
        clean_title = title.strip()
        tnorm = normalize(clean_title)
        if not tnorm:
            raise ValueError("片名不能为空")
        info_hash = ""
        norm_mag = ""
        if magnet.strip():
            norm_mag, info_hash = normalize_magnet(magnet.strip())

        now = time.time()
        with self._lock, self._conn() as c:
            existing = None
            if info_hash:
                existing = c.execute(
                    "SELECT * FROM preload_items WHERE info_hash = ? AND status != 'rotated'",
                    (info_hash,),
                ).fetchone()
            if not existing:
                existing = c.execute(
                    "SELECT * FROM preload_items WHERE title_norm = ? AND status != 'rotated'",
                    (tnorm,),
                ).fetchone()
            if existing:
                ex_id = existing["id"]
                new_fav = 1 if (favorite or existing["favorite"]) else 0
                new_force = 1 if (force_quota or existing["force_quota"]) else 0
                next_status = existing["status"]
                if next_status == "failed":
                    next_status = "queued" if (norm_mag or existing["magnet"]) else "resolving"
                c.execute(
                    """
                    UPDATE preload_items
                    SET favorite = ?, force_quota = ?,
                        cover = CASE WHEN ? != '' THEN ? ELSE cover END,
                        douban_id = CASE WHEN ? != '' THEN ? ELSE douban_id END,
                        magnet = CASE WHEN ? != '' THEN ? ELSE magnet END,
                        info_hash = CASE WHEN ? != '' THEN ? ELSE info_hash END,
                        release_name = CASE WHEN ? != '' THEN ? ELSE release_name END,
                        status = ?, error_msg = CASE WHEN ? = 'queued' THEN '' ELSE error_msg END
                    WHERE id = ?
                    """,
                    (
                        new_fav,
                        new_force,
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
                        next_status,
                        next_status,
                        ex_id,
                    ),
                )
                return self._row_to_dict(
                    c.execute("SELECT * FROM preload_items WHERE id = ?", (ex_id,)).fetchone()
                )

            item_id = "pl_" + secrets.token_hex(6)
            init_status = "queued" if norm_mag else "resolving"
            c.execute(
                """
                INSERT INTO preload_items(
                    id, title, title_norm, is_tv, year, cover, douban_id,
                    magnet, info_hash, release_name, resolution, favorite, force_quota,
                    status, total_bytes, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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

    def remove_item_files_and_row(self, item_id: str, mark_rotated: bool = False) -> bool:
        with self._lock, self._conn() as c:
            row = c.execute("SELECT * FROM preload_items WHERE id = ?", (item_id,)).fetchone()
            if not row:
                return False
            shutil.rmtree(self.raw_dir / item_id, ignore_errors=True)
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
        """Evict non-favorite ready items untouched longer than stale_days (or all non-favorite ready items on manual_rotate)."""
        now = now_ts if now_ts is not None else time.time()
        stale_sec = self.settings()["stale_days"] * 86400.0
        evicted: list[str] = []
        for it in self.list_items():
            if it["favorite"] or it["status"] != "ready":
                continue
            ref_ts = float(it.get("last_watched_at") or it.get("ready_at") or it["created_at"])
            if manual_rotate or (now - ref_ts) >= stale_sec:
                if self.remove_item_files_and_row(it["id"], mark_rotated=True):
                    evicted.append(it["title"])
        return evicted


def _probe_media_source(input_target: str, timeout: int = 35) -> dict:
    probe_cmd = [
        "ffprobe",
        "-v",
        "quiet",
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
) -> list[str]:
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error"]
    if input_target.startswith("http://"):
        cmd += ["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]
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


class _LoopbackRangeHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class PreloadManager:
    """Sequential `libtorrent` + piece-aware HTTP 206 Range + progressive `ffmpeg` EVENT-HLS engine."""

    def __init__(
        self,
        store: PreloadStore,
        *,
        gateway_url: str = DEFAULT_PUBLIC_GATEWAY,
        start_daemons: bool = True,
        enable_dht: bool = True,
        listen_interfaces: str = "0.0.0.0:51413,[::]:51413",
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
        self._range_server: _LoopbackRangeHTTPServer | None = None
        self._range_thread: threading.Thread | None = None
        self._range_secret = secrets.token_hex(16)
        self.range_port: int = 0

        self._thread: threading.Thread | None = None
        self._last_rotate_check: float = 0.0

    def start(self) -> None:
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
        for item_id in list(self._jobs.keys()):
            self.cancel_item(item_id)
        if self._thread:
            self._thread.join(timeout=4.0)
        if self._range_server:
            try:
                self._range_server.shutdown()
                self._range_server.server_close()
            except Exception:
                pass
            self._range_server = None
        self._lt_session = None

    def _recover_interrupted_items(self) -> None:
        """Reset in-flight items after container restart so libtorrent fast-resumes them cleanly."""
        for it in self.store.list_items():
            if it["status"] in ("downloading", "streaming", "remuxing"):
                if it.get("magnet"):
                    self.store.update_item(it["id"], status="queued", speed_bps=0, peers=0)
                else:
                    self.store.update_item(it["id"], status="resolving", speed_bps=0, peers=0)

    def _start_range_server(self) -> None:
        if self._range_server is not None:
            return
        mgr = self

        class RangeHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _parse_req(self) -> tuple[_ActiveTorrentJob, _EpisodeFile] | None:
                # Path: /raw/<secret>/<item_id>/<ep_idx>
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
                            # Wait briefly for disk flush if short read right at piece boundary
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
            "user_agent": "CuePreloader/2.2",
            "listen_interfaces": self.listen_interfaces,
            "enable_dht": bool(self.enable_dht),
            "enable_lsd": True,
            "enable_upnp": bool(self.enable_dht),
            "enable_natpmp": bool(self.enable_dht),
            "connections_limit": 140,
            "active_downloads": 2,
            "active_seeds": 0,
            "active_limit": 4,
            "download_rate_limit": max(256_000, int(st["max_dl_mbps"] * 125_000)),
            "upload_rate_limit": max(16_384, int(st["max_ul_kbps"]) * 1024),
        }
        try:
            self._lt_session = lt.session(base_settings)
        except Exception:
            # Fallback to ephemeral listen port if 51413 is already bound on host
            base_settings["listen_interfaces"] = "0.0.0.0:0,[::]:0"
            self._lt_session = lt.session(base_settings)

        if self.enable_dht:
            for router_host in ("router.bittorrent.com", "dht.transmissionbt.com", "router.utorrent.com"):
                try:
                    self._lt_session.add_dht_router(router_host, 6881)
                except Exception:
                    pass

    def sync_bandwidth_limits(self) -> None:
        if self._lt_session is None:
            return
        st = self.store.settings()
        now = time.time()
        tv_recent = (now - self.last_stream_ts) < 30.0
        # IMPORTANT: If user is actively watching an item via `边下边看` (`streaming`),
        # give full download bandwidth so Super Read-Ahead stays way ahead of 4K bitrate!
        # Only soften background downloads when TV is playing a DIFFERENT already-ready item.
        active_ids = set(self._jobs.keys())
        watching_unrelated_ready = tv_recent and bool(self.last_stream_item_id) and (
            self.last_stream_item_id not in active_ids
        )
        if watching_unrelated_ready:
            dl_bps = min(int(st["max_dl_mbps"] * 125_000), 4_000_000)  # 32 Mbps gentle background
            ul_bps = 16_384
        else:
            dl_bps = max(256_000, int(st["max_dl_mbps"] * 125_000))
            ul_bps = max(16_384, int(st["max_ul_kbps"]) * 1024)
        try:
            self._lt_session.apply_settings(
                {"download_rate_limit": dl_bps, "upload_rate_limit": ul_bps}
            )
        except Exception:
            pass

    def get_job(self, item_id: str) -> _ActiveTorrentJob | None:
        with self._lock:
            return self._jobs.get(item_id)

    def cancel_item(self, item_id: str) -> None:
        with self._lock:
            job = self._jobs.pop(item_id, None)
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
                self._lt_session.remove_torrent(job.handle)
            except Exception:
                pass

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
        step_ms: int = 60,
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
        """Block internal HTTP 206 reader until pieces covering `[offset..offset+length)` are verified on disk,
        while pushing a 64 MB Super Read-Ahead (`超前加载`) deadline window ahead of the playback/remux cursor.
        """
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
                    # Trigger non-blocking read-ahead boost for upcoming 64 MB before returning
                    try:
                        for idx, p in enumerate(range(p2 + 1, min(p_ahead + 1, p2 + 25))):
                            if not handle.have_piece(p):
                                handle.piece_priority(p, 7)
                                handle.set_piece_deadline(p, 400 + idx * 90)
                    except Exception:
                        pass
                    return True
                try:
                    handle.flush_cache()
                except Exception:
                    pass
                time.sleep(0.05)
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
                            handle.set_piece_deadline(p, 350 + idx * 90)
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
        head_len = min(active_ep.size, HEADER_WARM_BYTES)
        if head_len > 0:
            self._boost_byte_window(
                handle, ti, active_ep.file_index, 0, head_len, base_deadline_ms=0, step_ms=45
            )
        if active_ep.size > head_len:
            tail_len = min(active_ep.size - head_len, TAIL_WARM_BYTES)
            tail_off = active_ep.size - tail_len
            self._boost_byte_window(
                handle, ti, active_ep.file_index, tail_off, tail_len, base_deadline_ms=250, step_ms=55
            )

    def focus_episode(self, item_id: str, ep_idx: int, wait_playable_sec: float = 0.0) -> bool:
        """Prioritize `ep_idx` in a multi-episode season pack for immediate Watch-While-Downloading."""
        job = self.get_job(item_id)
        if job and not job.cancelled.is_set() and job.metadata_ready:
            if any(e.ep_idx == ep_idx for e in job.episodes):
                if job.focus_ep != ep_idx:
                    job.focus_ep = ep_idx
                    self.store.update_item(item_id, focus_ep=ep_idx)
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
        if ti is None:
            return False
        fs = ti.files()
        candidates: list[tuple[int, str, int]] = []
        for fi in range(fs.num_files()):
            rel = fs.file_path(fi)
            fsize = int(fs.file_size(fi))
            if fsize > 0 and Path(rel).suffix.lower() in VIDEO_EXTS:
                candidates.append((fi, rel, fsize))
        if not candidates:
            self.store.update_item(
                job.item_id,
                status="failed",
                speed_bps=0,
                peers=0,
                error_msg="种子中未检测到可播放的视频文件",
            )
            self.cancel_item(job.item_id)
            return False

        max_sz = max(c[2] for c in candidates)
        if max_sz > 200 * 1024 * 1024:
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
        if ep.size > head_len:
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

        def _worker() -> None:
            stream_url = (
                f"http://127.0.0.1:{self.range_port}/raw/{self._range_secret}/{job.item_id}/{ep_idx}"
            )
            try:
                shutil.rmtree(ep_dir, ignore_errors=True)
                ep_dir.mkdir(parents=True, exist_ok=True)
                meta = _probe_media_source(stream_url, timeout=45)
                ep.duration_sec = meta["duration_sec"]
                ep.height = meta["height"]
                cmd = _build_fmp4_hls_ffmpeg_cmd(stream_url, ep_dir, meta, event_mode=True)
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

    def _start_torrent_job(self, item: dict) -> None:
        if self._lt_session is None:
            self._start_libtorrent()
        if self._lt_session is None:
            self.store.update_item(item["id"], status="failed", error_msg="libtorrent 引擎不可用")
            return

        raw_root = self.store.raw_dir / item["id"]
        hls_root = self.store.hls_dir / item["id"]
        raw_root.mkdir(parents=True, exist_ok=True)
        hls_root.mkdir(parents=True, exist_ok=True)

        atp = lt.parse_magnet_uri(item["magnet"])
        atp.save_path = str(raw_root)
        atp.storage_mode = lt.storage_mode_t.storage_mode_sparse
        # Disable libtorrent auto-manage queue overrides so our sequential priorities stay authoritative
        atp.flags &= ~lt.torrent_flags.auto_managed
        existing_trackers = set(atp.trackers or [])
        for tr in PUBLIC_TRACKER_LIST:
            if tr not in existing_trackers:
                atp.trackers.append(tr)

        handle = self._lt_session.add_torrent(atp)
        handle.resume()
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
        self.store.update_item(item["id"], status="downloading", error_msg="")

    def resolve_missing_magnets(self) -> None:
        gw = GatewaySource({"url": self.gateway_url, "token": ""})
        for it in self.store.list_items():
            if self.stop_event.is_set():
                return
            if it["status"] != "resolving":
                continue
            try:
                candidates = gw.search(it["title"])
                chosen = choose_streamable_4k_candidate(it["title"], it.get("year"), candidates)
                if not chosen:
                    self.store.update_item(
                        it["id"],
                        status="failed",
                        error_msg="暂未检索到可直接流化的 4K/高清版本（已自动过滤蓝光原盘 ISO）",
                    )
                    continue
                mag = chosen.get("magnet") or gw.resolve(chosen)
                norm_mag, info_hash = normalize_magnet(mag)
                self.store.update_item(
                    it["id"],
                    magnet=norm_mag,
                    info_hash=info_hash,
                    release_name=chosen.get("name") or it["title"],
                    resolution=_extract_resolution(chosen) or 2160,
                    total_bytes=_extract_size_bytes(chosen),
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
            it for it in self.store.list_items() if it["status"] == "ready" and not it["favorite"]
        ]
        candidates.sort(key=lambda x: float(x.get("last_watched_at") or x.get("ready_at") or x["created_at"]))
        for cand in candidates:
            self.store.remove_item_files_and_row(cand["id"], mark_rotated=True)
            cur -= int(cand.get("storage_bytes") or 0)
            if cur + max(needed_bytes, 4 * 1024**3) <= cap:
                break

    def auto_fill_curated_batch(self, batch_target: int = 3) -> list[dict]:
        """Queue fresh curated 4K movies & TV series when quota permits and stale ones rotated out."""
        usage = self.store.traffic_usage()
        if usage["quota_reached"]:
            return []
        existing_norms = {normalize(it["title"]) for it in self.store.list_items(include_rotated=False)}
        rotated = self.store.rotated_norms()
        active_auto = [
            it
            for it in self.store.list_items()
            if not it["favorite"]
            and it["status"] in ("resolving", "queued", "downloading", "streaming", "remuxing", "ready")
        ]
        slots = max(0, batch_target - len(active_auto))
        added: list[dict] = []
        pool = sorted(CURATED_4K_POOL, key=lambda x: (normalize(x["title"]) in rotated, x["is_tv"]))
        for cand in pool:
            if len(added) >= slots:
                break
            tn = normalize(cand["title"])
            if tn in existing_norms or tn in rotated:
                continue
            item = self.store.upsert_item(
                title=cand["title"],
                is_tv=cand["is_tv"],
                year=cand["year"],
                cover=cand["cover"],
                douban_id=cand["douban_id"],
                favorite=False,
            )
            existing_norms.add(tn)
            added.append(item)
        if added:
            self.wake_event.set()
        return added

    def _poll_active_jobs(self) -> None:
        with self._lock:
            jobs = list(self._jobs.values())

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

            # Launch progressive EVENT-HLS remux for focused episode first, then subsequent episodes
            ordered_eps = [job.focus_ep] + [
                e.ep_idx for e in job.episodes if e.ep_idx != job.focus_ep
            ]
            for ep_idx in ordered_eps:
                if ep_idx in job.remux_done:
                    continue
                # Keep at most 1 live ffmpeg process per torrent to avoid competing seeks
                if not job.remux_threads:
                    if job.focus_ep != ep_idx and job.focus_ep in job.remux_done:
                        job.focus_ep = ep_idx
                        self._apply_episode_priorities(job)
                    self._maybe_launch_episode_remux(job, ep_idx)
                break

            # Aggregate HLS segment readiness across episodes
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
                # 100% downloaded & remuxed: stop torrent immediately (zero seeding!) and reclaim raw dir
                if self._lt_session is not None:
                    try:
                        self._lt_session.remove_torrent(job.handle)
                    except Exception:
                        pass
                with self._lock:
                    self._jobs.pop(job.item_id, None)
                shutil.rmtree(job.raw_root, ignore_errors=True)
                self.store.update_item(
                    job.item_id,
                    status="ready",
                    downloaded_bytes=max(total_bytes, done_bytes),
                    total_bytes=max(total_bytes, done_bytes),
                    speed_bps=0,
                    peers=0,
                    resolution=best_height,
                    episode_count=len(ep_json_list),
                    episodes=ep_json_list,
                    storage_bytes=total_hls_bytes,
                    buffered_secs=focus_buffered,
                    ready_at=time.time(),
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

            next_status = "streaming" if any_playable else ("remuxing" if st.is_seeding else "downloading")
            self.store.update_item(
                job.item_id,
                status=next_status,
                downloaded_bytes=max(done_bytes, int(item.get("downloaded_bytes") or 0)),
                total_bytes=total_bytes,
                speed_bps=0 if st.is_seeding else int(st.download_rate or 0),
                peers=0 if st.is_seeding else int(st.num_peers or 0),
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
            if self.store.settings()["auto_preload"]:
                self.auto_fill_curated_batch(batch_target=3)

        self._poll_active_jobs()

        # Enforce 100 GB/day & 500 GB/week broadband quota on active jobs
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

        # Resume any paused_quota job that now has quota or `force_quota=True`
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

        active_running = [
            it for it in self.store.list_items() if it["status"] in ("downloading", "streaming", "remuxing")
        ]
        if active_running:
            return

        waiting = [
            it
            for it in self.store.list_items()
            if it["status"] in ("paused_quota", "queued")
            and it.get("magnet")
            and (it["force_quota"] or not usage["quota_reached"])
        ]
        waiting.sort(key=lambda x: (not x["favorite"], x["created_at"]))
        if not waiting:
            return

        nxt = waiting[0]
        self._ensure_storage_headroom(int(nxt.get("total_bytes") or 0))
        try:
            self._start_torrent_job(nxt)
        except Exception as exc:
            self.store.update_item(nxt["id"], status="failed", error_msg=f"启动下载失败: {str(exc)[:150]}")

    def _loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.tick()
            except Exception:
                pass
            wait_sec = 1.5 if self._jobs else 4.5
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
    action: Literal["force", "favorite", "unfavorite", "focus_episode"]
    episode_index: int = 0


def create_preloader_app(
    directory: str | Path | None = None,
    *,
    api_token: str | None = None,
    media_secret: str | None = None,
    start_daemons: bool = True,
) -> FastAPI:
    data_dir = Path(directory or os.environ.get("CUE_PRELOAD_DATA", "/data/cue-preload"))
    tok = (api_token if api_token is not None else os.environ.get("CUE_PRELOAD_TOKEN", "")).strip()
    m_secret = (
        media_secret
        if media_secret is not None
        else (os.environ.get("CUE_MEDIA_SECRET") or tok or "cue-local-lan-media")
    ).strip()

    store = PreloadStore(data_dir)
    mgr = PreloadManager(store, start_daemons=start_daemons)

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
            )
        except ValueError as exc:
            return JSONResponse({"detail": str(exc)}, status_code=400)
        mgr.wake_event.set()
        return {"item": item, "usage": store.traffic_usage()}

    @app.post("/api/preload/items/{item_id}/action")
    def item_action(item_id: str, body: ItemActionBody, request: Request):
        _require_token(request)
        it = store.get_item(item_id)
        if not it:
            raise HTTPException(status_code=404, detail="预载条目不存在")
        if body.action == "force":
            next_st = it["status"]
            job = mgr.get_job(item_id)
            if it["status"] == "paused_quota":
                if job:
                    job.paused_for_quota = False
                    try:
                        job.handle.resume()
                    except Exception:
                        pass
                    next_st = "streaming" if it.get("playable") else "downloading"
                else:
                    next_st = "queued"
            updated = store.update_item(item_id, force_quota=True, status=next_st, error_msg="")
        elif body.action == "focus_episode":
            ep_i = max(0, int(body.episode_index))
            mgr.focus_episode(item_id, ep_i, wait_playable_sec=0.0)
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
        mgr.cancel_item(item_id)
        store.remove_item_files_and_row(item_id, mark_rotated=False)
        mgr.wake_event.set()
        return {"ok": True}

    @app.post("/api/preload/rotate")
    def rotate_batch(request: Request):
        _require_token(request)
        evicted = store.evict_stale_items(manual_rotate=True)
        added = mgr.auto_fill_curated_batch(batch_target=3)
        mgr.wake_event.set()
        return {"evicted": evicted, "added": [x["title"] for x in added], "items": store.list_items()}

    @app.get("/api/preload/vod")
    def apple_cms_vod(request: Request, ac: str = "videolist", wd: str = "", ids: str = ""):
        """Apple CMS compatible JSON feed of playable (`streaming` + `ready`) 4K items for Minimal TV & Web."""
        _require_token(request)
        playable_items = [
            it
            for it in store.list_items()
            if it["status"] in ("streaming", "ready") and it["episode_count"] > 0
        ]

        if ids.strip():
            wanted = {x.strip() for x in ids.split(",") if x.strip()}
            matched = [it for it in playable_items if it["id"] in wanted]
            for it in matched:
                store.mark_watched(it["id"])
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
            if it["status"] == "streaming":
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
            # Multi-episode season pack: prioritize & wait briefly if user selected an unbuffered episode
            mgr.focus_episode(item_id, ep_idx, wait_playable_sec=20.0)
        if not target.is_file():
            raise HTTPException(status_code=404, detail="Not found")
        return target

    def _serve_hls_path(item_id: str, path: Path, filename: str, cors: bool = False) -> Response:
        mgr.last_stream_ts = time.time()
        mgr.last_stream_item_id = item_id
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
        return _serve_hls_path(item_id, path, filename, cors=False)

    @app.get("/hls/{sig}/{exp}/{item_id}/{ep_idx}/{filename}")
    def lan_direct_hls_file(sig: str, exp: int, item_id: str, ep_idx: int, filename: str):
        """HMAC-signed direct LAN streaming endpoint for Minimal TV (`http://192.168.1.227:8768/hls/...`)."""
        if not verify_hls_access(m_secret, sig, item_id, ep_idx, exp):
            raise HTTPException(status_code=403, detail="播放签名已过期")
        path = _safe_hls_file(item_id, ep_idx, filename)
        return _serve_hls_path(item_id, path, filename, cors=True)

    return app


def main() -> None:
    import uvicorn

    host = os.environ.get("CUE_PRELOAD_HOST", "0.0.0.0")
    port = int(os.environ.get("CUE_PRELOAD_PORT", "8768"))
    uvicorn.run(create_preloader_app(), host=host, port=port, workers=1)


if __name__ == "__main__":
    main()
