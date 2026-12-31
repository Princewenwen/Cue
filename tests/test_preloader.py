import subprocess
import time

import libtorrent as lt
from fastapi.testclient import TestClient

from cinebridge.preloader import (
    PreloadManager,
    PreloadStore,
    choose_streamable_4k_candidate,
    create_preloader_app,
    prepare_hls_playlist_text,
    remux_media_to_fmp4_hls,
    sign_hls_access,
)

MAG_DUNE = "magnet:?xt=urn:btih:e170eb0bf3fe7b8f840cc4a5706aa0d79e1d67d3"
MAG_3BODY = "magnet:?xt=urn:btih:2222222222222222222222222222222222222222"


def test_default_quotas_are_100gb_daily_and_500gb_weekly(tmp_path):
    store = PreloadStore(tmp_path)
    st = store.settings()
    assert st["daily_limit_gb"] == 100.0
    assert st["weekly_limit_gb"] == 500.0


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


def test_choose_streamable_4k_filters_raw_bdmv_iso_and_supports_35gb_releases():
    cands = [
        {
            "title": "星际穿越",
            "name": "星际穿越.Interstellar.2014.2160p.UHD.BluRay.BDMV.88.6GB",
            "year": 2014,
            "resolution": 2160,
            "size": 88 * 1024**3,
        },
        {
            "title": "星际穿越",
            "name": "星际穿越.Interstellar.2014.IMAX.2160p.BluRay.H265.中字.33.5GB",
            "year": 2014,
            "resolution": 2160,
            "size": int(33.5 * 1024**3),
        },
    ]
    picked = choose_streamable_4k_candidate("星际穿越", 2014, cands)
    assert picked is not None
    assert "33.5GB" in picked["name"]


def test_event_hls_playlist_injects_start_offset_zero():
    event_m3u8 = (
        "#EXTM3U\n"
        "#EXT-X-VERSION:7\n"
        "#EXT-X-TARGETDURATION:4\n"
        "#EXT-X-MEDIA-SEQUENCE:0\n"
        "#EXT-X-PLAYLIST-TYPE:EVENT\n"
        "#EXT-X-MAP:URI=\"init.mp4\"\n"
        "#EXTINF:4.000000,\n"
        "seg_00000.m4s\n"
    )
    patched = prepare_hls_playlist_text(event_m3u8)
    assert "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES" in patched
    # Idempotent
    assert prepare_hls_playlist_text(patched) == patched


def test_fmp4_hls_remux_and_vod_and_signed_lan_streaming(tmp_path):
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
    # Verify `streaming` state IS immediately exposed in /api/preload/vod for Watch-While-Downloading!
    store.update_item(
        item["id"],
        status="streaming",
        resolution=2160,
        episode_count=1,
        buffered_secs=240.0,
        total_bytes=10 * 1024**3,
        downloaded_bytes=int(1.5 * 1024**3),
        episodes=[{"index": 0, "name": "第 1 集", "duration_sec": ep_meta["duration_sec"], "height": 2160}],
        storage_bytes=ep_meta["storage_bytes"],
    )

    client = TestClient(app)
    assert client.get("/api/preload/state").status_code == 401

    hdrs = {"X-Preload-Token": "tok-secret"}
    vod_res = client.get("/api/preload/vod?ac=videolist&wd=庆余年", headers=hdrs)
    assert vod_res.status_code == 200
    vod_list = vod_res.json()["list"]
    assert len(vod_list) == 1
    assert vod_list[0]["vod_name"] == "庆余年 第二季"
    assert "4K 边下边看" in vod_list[0]["vod_remarks"]
    assert "__CUE_HLS__/" in vod_list[0]["vod_play_url"]

    # Internal playlist fetch injects #EXT-X-START:TIME-OFFSET=0,PRECISE=YES and no-store cache
    m3u8_res = client.get(f"/api/preload/hls/{item['id']}/0/index.m3u8", headers=hdrs)
    assert m3u8_res.status_code == 200
    assert "init.mp4" in m3u8_res.text
    assert "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES" in m3u8_res.text
    assert m3u8_res.headers.get("cache-control") == "no-store"

    # Direct LAN HMAC-signed segment fetch (as Minimal TV ExoPlayer requests)
    exp = int(time.time()) + 3600
    sig = sign_hls_access("lan-hmac-secret", item["id"], 0, exp)
    m3u8_lan = client.get(f"/hls/{sig}/{exp}/{item['id']}/0/index.m3u8")
    assert m3u8_lan.status_code == 200
    assert m3u8_lan.headers.get("cache-control") == "no-store"

    seg_ok = client.get(f"/hls/{sig}/{exp}/{item['id']}/0/init.mp4")
    assert seg_ok.status_code == 200
    assert len(seg_ok.content) > 100

    # Tampered signature is rejected 403
    assert client.get(f"/hls/bad_sig/{exp}/{item['id']}/0/init.mp4").status_code == 403


def test_end_to_end_libtorrent_sequential_watch_while_downloading_pipeline(tmp_path):
    """Real loopback BitTorrent swarm test: seeder -> PreloadManager sequential download ->
    piece-aware HTTP 206 Range server -> progressive live ffmpeg EVENT-HLS -> ready transition.
    """
    seed_dir = tmp_path / "seed"
    seed_dir.mkdir()
    src_mkv = seed_dir / "Interstellar.2014.2160p.mkv"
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
            "color=c=darkslateblue:s=1280x720:d=5:r=24",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=48000:cl=stereo",
            "-shortest",
            "-c:v",
            "libx265",
            "-preset",
            "ultrafast",
            "-g",
            "24",
            "-c:a",
            "aac",
            str(src_mkv),
        ],
        check=True,
        timeout=30,
    )

    fs = lt.file_storage()
    lt.add_files(fs, str(src_mkv))
    ct = lt.create_torrent(fs, 16384)
    lt.set_piece_hashes(ct, str(seed_dir))
    ti = lt.torrent_info(ct.generate())

    seeder = lt.session(
        {
            "listen_interfaces": "127.0.0.1:0",
            "enable_dht": False,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
        }
    )
    seed_port = seeder.listen_port()
    seed_atp = lt.add_torrent_params()
    seed_atp.ti = ti
    seed_atp.save_path = str(seed_dir)
    seed_h = seeder.add_torrent(seed_atp)

    magnet = f"{lt.make_magnet_uri(ti)}&x.pe=127.0.0.1:{seed_port}"

    store = PreloadStore(tmp_path / "preload_store")
    mgr = PreloadManager(
        store,
        start_daemons=True,
        enable_dht=False,
        listen_interfaces="127.0.0.1:0",
    )
    mgr.start()
    try:
        item = store.upsert_item(title="星际穿越", year=2014, magnet=magnet, favorite=True)
        mgr.wake_event.set()

        deadline = time.time() + 25.0
        final_item = None
        while time.time() < deadline:
            cur = store.get_item(item["id"])
            if cur and cur["status"] == "ready":
                final_item = cur
                break
            time.sleep(0.3)

        assert final_item is not None, f"Pipeline did not reach ready: {store.get_item(item['id'])}"
        assert final_item["playable"] is True
        assert final_item["episode_count"] == 1
        assert final_item["storage_bytes"] > 0
        # Raw torrent directory is cleaned up after HLS completion (zero duplicate disk waste, zero seeding)
        assert not (store.raw_dir / item["id"]).exists()
        m3u8_text = (store.hls_dir / item["id"] / "0" / "index.m3u8").read_text(encoding="utf-8")
        assert "#EXT-X-ENDLIST" in m3u8_text
        assert "seg_00000.m4s" in m3u8_text
    finally:
        mgr.stop()
        seeder.remove_torrent(seed_h)
