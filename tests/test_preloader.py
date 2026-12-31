import subprocess
import time
from pathlib import Path

from fastapi.testclient import TestClient

from cinebridge.preloader import (
    PreloadStore,
    choose_streamable_4k_candidate,
    create_preloader_app,
    remux_media_to_fmp4_hls,
    sign_hls_access,
)

MAG_DUNE = "magnet:?xt=urn:btih:e170eb0bf3fe7b8f840cc4a5706aa0d79e1d67d3"
MAG_3BODY = "magnet:?xt=urn:btih:2222222222222222222222222222222222222222"


def test_quota_ledger_persists_across_deletions_and_enforces_daily_weekly_caps(tmp_path):
    store = PreloadStore(tmp_path)
    store.save_settings({"daily_limit_gb": 2.0, "weekly_limit_gb": 5.0, "stale_days": 7})

    now = 1798700000.0
    store.record_traffic(int(1.5 * 1024**3), now_ts=now)
    u1 = store.traffic_usage(now_ts=now)
    assert u1["quota_reached"] is False

    # Crossing 2.0 GB daily cap triggers quota_reached
    store.record_traffic(int(0.6 * 1024**3), now_ts=now)
    u2 = store.traffic_usage(now_ts=now)
    assert u2["quota_reached"] is True
    assert "今日" in u2["quota_reason"]

    # Deleting/rotating items does NOT reset daily/weekly ISP broadband ledger
    it = store.upsert_item(title="沙丘2", magnet=MAG_DUNE, favorite=False)
    store.remove_item_files_and_row(it["id"], mark_rotated=True)
    assert store.traffic_usage(now_ts=now)["today_bytes"] == u2["today_bytes"]
    assert "沙丘2" in {x for x in ["沙丘2"] if "沙丘2" in it["title"]}


def test_stale_rotation_protects_user_favorites_and_evicts_unwatched_auto_items(tmp_path):
    store = PreloadStore(tmp_path)
    store.save_settings({"stale_days": 10})

    fav = store.upsert_item(title="星际穿越", magnet=MAG_DUNE, favorite=True)
    auto_old = store.upsert_item(title="三体", is_tv=True, magnet=MAG_3BODY, favorite=False)

    t0 = 1798000000.0
    store.update_item(fav["id"], status="ready", ready_at=t0, episode_count=1)
    store.update_item(auto_old["id"], status="ready", ready_at=t0, episode_count=8)

    # 12 days later (> 10 days stale_days): auto_old is rotated out, favorite stays ready!
    evicted = store.evict_stale_items(manual_rotate=False, now_ts=t0 + 12 * 86400)
    assert evicted == ["三体"]
    remaining = store.list_items()
    assert [x["title"] for x in remaining] == ["星际穿越"]
    assert remaining[0]["status"] == "ready"


def test_choose_streamable_4k_filters_raw_bdmv_iso():
    cands = [
        {
            "title": "沙丘2",
            "name": "沙丘2.Dune.Part.Two.2024.2160p.UHD.BluRay.BDMV.78.6GB",
            "year": 2024,
            "resolution": 2160,
            "size": 78 * 1024**3,
        },
        {
            "title": "沙丘2",
            "name": "沙丘2.Dune.Part.Two.2024.2160p.WEB-DL.H265.杜比视界.中字.16.4GB",
            "year": 2024,
            "resolution": 2160,
            "size": 16 * 1024**3,
        },
    ]
    picked = choose_streamable_4k_candidate("沙丘2", 2024, cands)
    assert picked is not None
    assert "WEB-DL" in picked["name"]


def test_fmp4_hls_remux_and_vod_and_signed_lan_streaming(tmp_path):
    # Synthesize a real 1-second 3840x2160 4K HEVC + AAC MP4 clip via ffmpeg
    sample_mp4 = tmp_path / "sample_4k.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=c=navy:s=3840x2160:d=1:r=24",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=48000:cl=stereo",
            "-shortest",
            "-c:v",
            "libx265",
            "-preset",
            "ultrafast",
            "-c:a",
            "aac",
            str(sample_mp4),
        ],
        check=True,
        timeout=30,
    )

    app = create_preloader_app(
        tmp_path / "preload_data",
        api_token="tok-secret",
        media_secret="lan-hmac-secret",
        start_daemons=False,
    )
    store: PreloadStore = app.state.store
    item = store.upsert_item(title="庆余年 第二季", is_tv=True, year=2024, magnet=MAG_3BODY, favorite=True)

    ep_meta = remux_media_to_fmp4_hls(sample_mp4, store.hls_dir / item["id"] / "0")
    assert ep_meta["height"] == 2160
    store.update_item(
        item["id"],
        status="ready",
        resolution=2160,
        episode_count=1,
        episodes=[{"index": 0, "name": "第 1 集", "duration_sec": ep_meta["duration_sec"], "height": 2160}],
        storage_bytes=ep_meta["storage_bytes"],
        ready_at=time.time(),
    )

    client = TestClient(app)
    assert client.get("/api/preload/state").status_code == 401

    hdrs = {"X-Preload-Token": "tok-secret"}
    vod_res = client.get("/api/preload/vod?ac=videolist&wd=庆余年", headers=hdrs)
    assert vod_res.status_code == 200
    vod_list = vod_res.json()["list"]
    assert len(vod_list) == 1
    assert vod_list[0]["vod_name"] == "庆余年 第二季"
    assert "__CUE_HLS__/" in vod_list[0]["vod_play_url"]

    # Internal playlist fetch
    m3u8_res = client.get(f"/api/preload/hls/{item['id']}/0/index.m3u8", headers=hdrs)
    assert m3u8_res.status_code == 200
    assert "init.mp4" in m3u8_res.text

    # Direct LAN HMAC-signed segment fetch (as Minimal TV ExoPlayer requests)
    exp = int(time.time()) + 3600
    sig = sign_hls_access("lan-hmac-secret", item["id"], 0, exp)
    seg_ok = client.get(f"/hls/{sig}/{exp}/{item['id']}/0/init.mp4")
    assert seg_ok.status_code == 200
    assert len(seg_ok.content) > 100

    # Tampered signature is rejected 403
    assert client.get(f"/hls/bad_sig/{exp}/{item['id']}/0/init.mp4").status_code == 403
