"""Quota-guarded 4K BitTorrent Preload, Fast fMP4-HLS Remux, and Stale-Rotation Service.

Runs on the home LAN server (with large SSD storage) to pre-download favorited & curated
4K movies and TV series within strict daily/weekly broadband byte quotas, remuxing losslessly
(`-c:v copy`) into fMP4 HLS so the unmodified Minimal TV Android app streams 4K instantaneously
over local Gigabit LAN (`192.168.1.227`) with zero waiting and zero seeding upload hog.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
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

VIDEO_EXTS = {".mkv", ".mp4", ".m4v", ".ts", ".m2ts", ".mov", ".webm", ".avi"}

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

PUBLIC_TRACKERS = ",".join([
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce",
    "http://tracker.opentrackr.org:1337/announce",
])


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


def verify_hls_access(secret: str, sig: str, item_id: str, ep_idx: int, exp_ts: int, now_ts: float | None = None) -> bool:
    now = now_ts if now_ts is not None else time.time()
    if exp_ts < now or not sig or not secret:
        return False
    expected = sign_hls_access(secret, item_id, ep_idx, exp_ts)
    return hmac.compare_digest(sig.encode("utf-8"), expected.encode("utf-8"))


def _natural_sort_key(path: Path) -> list:
    parts = re.split(r"(\d+)", path.name.casefold())
    return [int(p) if p.isdigit() else p for p in parts]


def choose_streamable_4k_candidate(title: str, year: int | None, candidates: list[dict], max_bytes: int = 38 * 1024**3) -> dict | None:
    """Select best streamable 4K/1080P release, filtering out unplayable raw BDMV/ISO discs and oversized packs."""
    streamable = []
    for c in candidates:
        name = f"{c.get('name', '')} {c.get('title', '')}"
        if _is_raw_disc(name):
            continue
        sz = _extract_size_bytes(c)
        if sz > max_bytes:
            continue
        streamable.append(c)
    picked = choose_candidate(title, year, streamable or candidates)
    if picked and _is_raw_disc(f"{picked.get('name', '')} {picked.get('title', '')}"):
        return None
    return picked


class PreloadStore:
    DEFAULTS = {
        "daily_limit_gb": "20",
        "weekly_limit_gb": "80",
        "max_storage_gb": "100",
        "max_dl_mbps": "40",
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
        cur = self.settings()
        with self._lock, self._conn() as c:
            for k in self.DEFAULTS:
                if k in updates and updates[k] is not None:
                    val = updates[k]
                    if isinstance(val, bool):
                        sval = "1" if val else "0"
                    else:
                        sval = str(val)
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
                "SELECT COALESCE(SUM(storage_bytes), 0) AS used FROM preload_items WHERE status = 'ready'"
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
                    "ORDER BY CASE status WHEN 'ready' THEN 0 WHEN 'downloading' THEN 1 WHEN 'remuxing' THEN 2 ELSE 3 END, "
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
                    "UPDATE preload_items SET status = 'rotated', storage_bytes = 0, speed_bps = 0 WHERE id = ?",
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


class Aria2Client:
    def __init__(self, rpc_url: str, secret: str):
        self.rpc_url = rpc_url
        self.secret = secret
        self.http = httpx.Client(timeout=6.0, trust_env=False)

    def call(self, method: str, params: list | None = None):
        full_params = [f"token:{self.secret}", *(params or [])]
        r = self.http.post(
            self.rpc_url,
            json={"jsonrpc": "2.0", "id": "preloader", "method": f"aria2.{method}", "params": full_params},
        )
        r.raise_for_status()
        body = r.json()
        if "error" in body:
            raise RuntimeError(body["error"].get("message", "aria2 error"))
        return body.get("result")


def remux_media_to_fmp4_hls(src_file: Path, out_dir: Path) -> dict:
    """Losslessly copy 4K HEVC/H264 video (`-c:v copy`) into VOD fMP4 HLS segments (`init.mp4` + `seg_*.m4s`)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    probe_cmd = [
        "ffprobe",
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(src_file),
    ]
    probe_raw = subprocess.check_output(probe_cmd, text=True, timeout=30)
    probe = json.loads(probe_raw or "{}")
    streams = probe.get("streams") or []
    v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    if not v_stream:
        raise ValueError(f"未检测到视频轨: {src_file.name}")
    a_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)

    height = int(v_stream.get("height") or 0)
    width = int(v_stream.get("width") or 0)
    v_codec = str(v_stream.get("codec_name") or "").lower()
    a_codec = str(a_stream.get("codec_name") or "").lower() if a_stream else ""
    a_channels = int(a_stream.get("channels") or 2) if a_stream else 0
    duration = float((probe.get("format") or {}).get("duration") or 0.0)

    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(src_file), "-map", "0:v:0"]
    if a_stream:
        cmd += ["-map", "0:a:0"]
    cmd += ["-c:v", "copy"]
    if v_codec in ("hevc", "h265"):
        cmd += ["-tag:v", "hvc1"]
    if a_stream:
        if a_codec == "aac" and a_channels <= 2:
            cmd += ["-c:a", "copy"]
        else:
            cmd += ["-c:a", "aac", "-b:a", "256k", "-ac", "2"]
    cmd += [
        "-sn",
        "-f",
        "hls",
        "-hls_time",
        "6",
        "-hls_playlist_type",
        "vod",
        "-hls_segment_type",
        "fmp4",
        "-hls_fmp4_init_filename",
        "init.mp4",
        "-hls_segment_filename",
        str(out_dir / "seg_%05d.m4s"),
        str(out_dir / "index.m3u8"),
    ]
    subprocess.run(cmd, check=True, timeout=1800)
    m3u8_path = out_dir / "index.m3u8"
    if not m3u8_path.is_file() or "#EXTM3U" not in m3u8_path.read_text(encoding="utf-8", errors="ignore"):
        raise RuntimeError("HLS 清单生成失败")
    size_bytes = sum(f.stat().st_size for f in out_dir.iterdir() if f.is_file())
    return {
        "width": width,
        "height": height or (2160 if width >= 3200 else 1080),
        "duration_sec": round(duration, 1),
        "storage_bytes": size_bytes,
    }


class PreloadManager:
    def __init__(
        self,
        store: PreloadStore,
        *,
        gateway_url: str = DEFAULT_PUBLIC_GATEWAY,
        start_daemons: bool = True,
    ):
        self.store = store
        self.gateway_url = gateway_url
        self.start_daemons = start_daemons
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()
        self.last_stream_ts: float = 0.0
        self._aria2_proc: subprocess.Popen | None = None
        self._aria2_secret = secrets.token_hex(16)
        self.aria2 = Aria2Client("http://127.0.0.1:16800/jsonrpc", self._aria2_secret)
        self._thread: threading.Thread | None = None
        self._last_rotate_check: float = 0.0
        self._throttled_for_tv: bool = False

    def start(self) -> None:
        if not self.start_daemons:
            return
        self._start_aria2()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="preload-supervisor")
        self._thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self.wake_event.set()
        if self._thread:
            self._thread.join(timeout=4.0)
        if self._aria2_proc and self._aria2_proc.poll() is None:
            self._aria2_proc.terminate()
            try:
                self._aria2_proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                self._aria2_proc.kill()

    def _start_aria2(self) -> None:
        if shutil.which("aria2c") is None:
            return
        st = self.store.settings()
        dl_limit = f"{max(1, int(st['max_dl_mbps'] * 125))}K"
        ul_limit = f"{max(16, int(st['max_ul_kbps']))}K"
        cmd = [
            "aria2c",
            "--enable-rpc=true",
            "--rpc-listen-all=false",
            "--rpc-listen-port=16800",
            f"--rpc-secret={self._aria2_secret}",
            "--seed-time=0",
            "--bt-stop-timeout=300",
            "--bt-detach-seed-only=true",
            f"--max-overall-download-limit={dl_limit}",
            f"--max-overall-upload-limit={ul_limit}",
            "--enable-dht=true",
            "--enable-peer-exchange=true",
            "--bt-enable-lpd=false",
            f"--bt-tracker={PUBLIC_TRACKERS}",
            "--follow-torrent=mem",
            "--max-concurrent-downloads=1",
            "--file-allocation=none",
            "--quiet=true",
        ]
        self._aria2_proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(25):
            try:
                self.aria2.call("getVersion")
                return
            except Exception:
                time.sleep(0.15)

    def sync_aria2_limits(self) -> None:
        if not self._aria2_proc:
            return
        st = self.store.settings()
        tv_busy = (time.time() - self.last_stream_ts) < 30.0
        dl_limit = "512K" if tv_busy else f"{max(1, int(st['max_dl_mbps'] * 125))}K"
        ul_limit = "16K" if tv_busy else f"{max(16, int(st['max_ul_kbps']))}K"
        self._throttled_for_tv = tv_busy
        try:
            self.aria2.call(
                "changeGlobalOption",
                [{"max-overall-download-limit": dl_limit, "max-overall-upload-limit": ul_limit}],
            )
        except Exception:
            pass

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
                        error_msg="暂未检索到可直接流化的 4K/高清版本（已自动过滤超大容量蓝光原盘 ISO）",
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

    def _remux_completed_download(self, item: dict) -> None:
        item_raw = self.store.raw_dir / item["id"]
        files = [
            p
            for p in item_raw.rglob("*")
            if p.is_file() and p.suffix.lower() in VIDEO_EXTS and not p.name.endswith(".aria2")
        ]
        if not files:
            self.store.update_item(item["id"], status="failed", error_msg="种子下载完成但未找到可播放视频文件")
            return
        max_sz = max(p.stat().st_size for p in files)
        if max_sz > 200 * 1024 * 1024:
            files = [p for p in files if p.stat().st_size >= 30 * 1024 * 1024]
        files.sort(key=_natural_sort_key)

        item_hls = self.store.hls_dir / item["id"]
        shutil.rmtree(item_hls, ignore_errors=True)
        episodes = []
        total_hls_bytes = 0
        best_height = 0
        for idx, vf in enumerate(files):
            ep_meta = remux_media_to_fmp4_hls(vf, item_hls / str(idx))
            total_hls_bytes += ep_meta["storage_bytes"]
            best_height = max(best_height, ep_meta["height"])
            episodes.append(
                {
                    "index": idx,
                    "name": f"第 {idx + 1} 集" if len(files) > 1 else "4K 正片",
                    "duration_sec": ep_meta["duration_sec"],
                    "height": ep_meta["height"],
                }
            )
        shutil.rmtree(item_raw, ignore_errors=True)
        self.store.update_item(
            item["id"],
            status="ready",
            is_tv=bool(item["is_tv"] or len(episodes) > 1),
            resolution=best_height or item["resolution"] or 2160,
            episode_count=len(episodes),
            episodes=episodes,
            storage_bytes=total_hls_bytes,
            speed_bps=0,
            ready_at=time.time(),
            error_msg="",
        )

    def _ensure_storage_headroom(self, needed_bytes: int) -> None:
        usage = self.store.traffic_usage()
        cap = usage["max_storage_bytes"]
        cur = usage["storage_bytes"]
        if cur + max(needed_bytes, 4 * 1024**3) <= cap:
            return
        # Evict oldest non-favorite ready items first to make room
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
            if not it["favorite"] and it["status"] in ("resolving", "queued", "downloading", "remuxing", "ready")
        ]
        slots = max(0, batch_target - len(active_auto))
        added: list[dict] = []
        # Alternate between movies and TV series so both categories stay fresh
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

    def tick(self) -> None:
        self.resolve_missing_magnets()
        self.sync_aria2_limits()

        now = time.time()
        if now - self._last_rotate_check >= 1800:
            self._last_rotate_check = now
            self.store.evict_stale_items(manual_rotate=False, now_ts=now)
            if self.store.settings()["auto_preload"]:
                self.auto_fill_curated_batch(batch_target=3)

        if not self._aria2_proc:
            return

        # Poll existing aria2 tasks
        for it in self.store.list_items():
            gid = it.get("aria2_gid") or ""
            if not gid or it["status"] not in ("downloading", "paused_quota"):
                continue
            try:
                st = self.aria2.call(
                    "tellStatus",
                    [gid, ["gid", "status", "totalLength", "completedLength", "downloadSpeed", "followedBy", "errorMessage"]],
                )
            except Exception:
                continue
            followed = st.get("followedBy") or []
            if followed:
                new_gid = followed[-1]
                self.store.update_item(it["id"], aria2_gid=new_gid)
                continue
            completed = int(st.get("completedLength") or 0)
            total = int(st.get("totalLength") or it.get("total_bytes") or 0)
            speed = int(st.get("downloadSpeed") or 0)
            prev_dl = int(it.get("downloaded_bytes") or 0)
            if completed > prev_dl:
                self.store.record_traffic(completed - prev_dl)
            a_status = st.get("status")
            if a_status == "complete":
                self.store.update_item(
                    it["id"],
                    downloaded_bytes=max(completed, prev_dl),
                    total_bytes=max(total, completed),
                    speed_bps=0,
                    status="remuxing",
                )
                try:
                    self.aria2.call("removeDownloadResult", [gid])
                except Exception:
                    pass
                try:
                    self._remux_completed_download(self.store.get_item(it["id"]) or it)
                except Exception as exc:
                    self.store.update_item(it["id"], status="failed", error_msg=f"4K 转封装失败: {str(exc)[:160]}")
            elif a_status == "error":
                self.store.update_item(
                    it["id"],
                    status="failed",
                    speed_bps=0,
                    error_msg=str(st.get("errorMessage") or "种子连接或下载异常")[:180],
                )
            else:
                self.store.update_item(
                    it["id"],
                    downloaded_bytes=max(completed, prev_dl),
                    total_bytes=max(total, prev_dl),
                    speed_bps=speed if a_status == "active" else 0,
                )

        # Enforce daily & weekly broadband quota on active downloads
        usage = self.store.traffic_usage()
        items = self.store.list_items()
        if usage["quota_reached"]:
            for it in items:
                if it["status"] == "downloading" and not it["force_quota"] and it.get("aria2_gid"):
                    try:
                        self.aria2.call("pause", [it["aria2_gid"]])
                    except Exception:
                        pass
                    self.store.update_item(
                        it["id"], status="paused_quota", speed_bps=0, error_msg=usage["quota_reason"]
                    )
            return

        # Resume paused_quota or start next queued download (1 concurrent task to protect broadband)
        active_dl = [it for it in items if it["status"] == "downloading"]
        if active_dl:
            return

        waiting = [
            it
            for it in items
            if it["status"] in ("paused_quota", "queued")
            and it.get("magnet")
            and (it["force_quota"] or not usage["quota_reached"])
        ]
        waiting.sort(key=lambda x: (not x["favorite"], x["created_at"]))
        if not waiting:
            return

        nxt = waiting[0]
        self._ensure_storage_headroom(int(nxt.get("total_bytes") or 0))
        if nxt.get("aria2_gid") and nxt["status"] == "paused_quota":
            try:
                self.aria2.call("unpause", [nxt["aria2_gid"]])
                self.store.update_item(nxt["id"], status="downloading", error_msg="")
                return
            except Exception:
                pass

        out_dir = self.store.raw_dir / nxt["id"]
        out_dir.mkdir(parents=True, exist_ok=True)
        try:
            gid = self.aria2.call(
                "addUri",
                [[nxt["magnet"]], {"dir": str(out_dir), "seed-time": "0"}],
            )
            self.store.update_item(nxt["id"], aria2_gid=str(gid), status="downloading", error_msg="")
        except Exception as exc:
            self.store.update_item(nxt["id"], status="failed", error_msg=f"启动下载失败: {str(exc)[:150]}")

    def _loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.tick()
            except Exception:
                pass
            self.wake_event.wait(timeout=5.0)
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
    daily_limit_gb: float | None = Field(default=None, ge=1.0, le=1000.0)
    weekly_limit_gb: float | None = Field(default=None, ge=2.0, le=5000.0)
    max_storage_gb: float | None = Field(default=None, ge=10.0, le=4000.0)
    max_dl_mbps: float | None = Field(default=None, ge=2.0, le=1000.0)
    max_ul_kbps: int | None = Field(default=None, ge=16, le=50000)
    stale_days: int | None = Field(default=None, ge=1, le=180)
    auto_preload: bool | None = None


class ItemActionBody(BaseModel):
    model_config = ConfigDict(extra="ignore")
    action: Literal["force", "favorite", "unfavorite"]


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
        if not cand or not hmac.compare_digest(cand.encode("utf-8"), tok.encode("utf-8")):
            raise HTTPException(status_code=401, detail="未授权的预载服务请求")

    @app.get("/healthz")
    def healthz():
        return {"ok": True, "service": "cue-preloader"}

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
        mgr.sync_aria2_limits()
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
            updated = store.update_item(
                item_id,
                force_quota=True,
                status="queued" if it["status"] == "paused_quota" and not it.get("aria2_gid") else it["status"],
            )
            if it["status"] == "paused_quota" and it.get("aria2_gid") and mgr._aria2_proc:
                try:
                    mgr.aria2.call("unpause", [it["aria2_gid"]])
                    updated = store.update_item(item_id, status="downloading", error_msg="")
                except Exception:
                    updated = store.update_item(item_id, status="queued", aria2_gid="")
        elif body.action == "favorite":
            updated = store.update_item(item_id, favorite=True)
        else:
            updated = store.update_item(item_id, favorite=False)
        mgr.wake_event.set()
        return {"item": updated}

    @app.delete("/api/preload/items/{item_id}")
    def delete_item(item_id: str, request: Request):
        _require_token(request)
        it = store.get_item(item_id)
        if it and it.get("aria2_gid") and mgr._aria2_proc:
            try:
                mgr.aria2.call("forceRemove", [it["aria2_gid"]])
            except Exception:
                pass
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
        """Apple CMS compatible JSON feed of ready 4K items for zero-APK-change Minimal TV injection."""
        _require_token(request)
        ready_items = [it for it in store.list_items() if it["status"] == "ready" and it["episode_count"] > 0]

        if ids.strip():
            wanted = {x.strip() for x in ids.split(",") if x.strip()}
            matched = [it for it in ready_items if it["id"] in wanted]
            for it in matched:
                store.mark_watched(it["id"])
        elif wd.strip():
            q_norm = normalize(wd.strip())
            matched = [
                it
                for it in ready_items
                if q_norm in it["title_norm"] or it["title_norm"] in q_norm
            ]
        else:
            matched = ready_items

        vod_list = []
        for it in matched:
            eps = it.get("episodes") or [{"index": 0, "name": "4K 正片"}]
            play_pairs = [
                f"{ep.get('name') or f'第{i+1}集'}$__CUE_HLS__/{it['id']}/{ep.get('index', i)}/index.m3u8"
                for i, ep in enumerate(eps)
            ]
            res_tag = "4K 原盘预载" if int(it.get("resolution") or 0) >= 2160 else "高清预载"
            vod_list.append(
                {
                    "vod_id": it["id"],
                    "vod_name": it["title"],
                    "type_name": "4K剧集" if it["is_tv"] else "4K电影",
                    "vod_pic": it.get("cover") or "",
                    "vod_year": str(it["year"] or ""),
                    "vod_remarks": f"{res_tag} · 局域网秒播",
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
        if not str(target).startswith(str(root) + os.sep) or not target.is_file():
            raise HTTPException(status_code=404, detail="Not found")
        return target

    @app.get("/api/preload/hls/{item_id}/{ep_idx}/{filename}")
    def internal_hls_file(item_id: str, ep_idx: int, filename: str, request: Request):
        _require_token(request)
        path = _safe_hls_file(item_id, ep_idx, filename)
        mgr.last_stream_ts = time.time()
        store.mark_watched(item_id)
        mtype = (
            "application/vnd.apple.mpegurl"
            if filename.endswith(".m3u8")
            else ("video/mp4" if filename.endswith((".mp4", ".m4s")) else "video/mp2t")
        )
        return FileResponse(path, media_type=mtype)

    @app.get("/hls/{sig}/{exp}/{item_id}/{ep_idx}/{filename}")
    def lan_direct_hls_file(sig: str, exp: int, item_id: str, ep_idx: int, filename: str):
        """HMAC-signed direct LAN streaming endpoint for Minimal TV (`http://192.168.1.227:8768/hls/...`)."""
        if not verify_hls_access(m_secret, sig, item_id, ep_idx, exp):
            raise HTTPException(status_code=403, detail="播放签名已过期")
        path = _safe_hls_file(item_id, ep_idx, filename)
        mgr.last_stream_ts = time.time()
        mtype = (
            "application/vnd.apple.mpegurl"
            if filename.endswith(".m3u8")
            else ("video/mp4" if filename.endswith((".mp4", ".m4s")) else "video/mp2t")
        )
        return FileResponse(
            path,
            media_type=mtype,
            headers={
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "private, max-age=3600",
            },
        )

    return app


def main() -> None:
    import uvicorn

    host = os.environ.get("CUE_PRELOAD_HOST", "0.0.0.0")
    port = int(os.environ.get("CUE_PRELOAD_PORT", "8768"))
    uvicorn.run(create_preloader_app(), host=host, port=port, workers=1)


if __name__ == "__main__":
    main()
