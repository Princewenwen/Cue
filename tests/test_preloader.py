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



def test_interstellar_real_world_candidates_exclude_documentary_and_raw_diy_both_backend_and_js():
    from pathlib import Path as _P
    import json as _json
    from cinebridge.preloader import rank_streamable_candidates

    real_cands = [
        {
            "id": "r_diy",
            "title": "0227 星际穿越 4k Interstellar",
            "year": 2014,
            "resolution": 2160,
            "name": "0227.星际穿越.4k.Interstellar.2014.ULTRAHD.Blu-ray.2160p.HEVC.DTS-HD.MA.5.1[原盘DIY国语音轨 特效四字幕][4ksj.com]",
        },
        {
            "id": "r_doc20",
            "title": "《星际穿越》中的科学[全20集][国语配音+中文字幕",
            "year": 2023,
            "resolution": 2160,
            "name": "《星际穿越》中的科学[全20集][国语配音+中文字幕].2023.2160p.IQ.WEB-DL.H265.DDP2.0-LelveTV 28.25GB",
        },
        {
            "id": "r_doc15",
            "title": "《星际穿越》中的科学+探索频道星际穿越的科学 The Science Of Interstellar",
            "year": 2015,
            "resolution": 1080,
            "name": "《星际穿越》中的科学+探索频道星际穿越的科学 The.Science.Of.Interstellar.2015.1080p.BluRay.x264-HANDJOB 4.02GB",
        },
        {
            "id": "r_2xbd",
            "title": "星际穿越 2xBD[台版]Interstellar",
            "year": 2014,
            "resolution": 1080,
            "name": "星际穿越 2xBD[台版]Interstellar.2014.2-DISC.BluRay.1080p.AVC.DTS 68GB-31484",
        },
        {
            "id": "r_terminal",
            "title": "星际穿越+星际启示录 Interstellar",
            "year": 2014,
            "resolution": 2160,
            "name": "星际穿越+星际启示录 Interstellar.2014.2160p.BluRay.x265.10bit.HDR.DTS-HD.MA.5.1-TERMiNAL 33.48GB-83590",
        },
        {
            "id": "r_nosivid",
            "title": "星际穿越+星际启示录 Interstellar",
            "year": 2014,
            "resolution": 2160,
            "name": "星际穿越+星际启示录 Interstellar.2014.2160p.WEB-DL.DTS-HD.MA.5.1.DV.MKV.x265-NOSiViD 33.58GB-20861",
        },
    ]

    # 1) Backend ranking strictly keeps ONLY the two genuine 2014 4K feature releases
    ranked = rank_streamable_candidates("星际穿越", 2014, real_cands, is_tv=False, limit=5)
    assert [c["id"] for c in ranked] == ["r_nosivid", "r_terminal"] or [c["id"] for c in ranked] == [
        "r_terminal",
        "r_nosivid",
    ]

    # 2) Frontend JS sortSearchItems + pickTopStreamableCandidates also picks ONLY the genuine 2014 4K feature releases
    js_src = (_P(__file__).resolve().parents[1] / "cinebridge" / "static" / "app.js").read_text(encoding="utf-8")
    s1 = js_src.index("const LEADING_TECH_OR_YEAR_RE =")
    e1 = js_src.index("function extractMagnetHash(")
    s2 = js_src.index("function pickTopStreamableCandidates(")
    e2 = js_src.index("function render4kHeroSectionHtml(")
    probe = f"""
    const state = {{ query: "星际穿越" }};
    function activeDeckKey() {{ return "featured"; }}
    {js_src[s1:e1]}
    {js_src[s2:e2]}
    const cands = {_json.dumps(real_cands)};
    const sorted = sortSearchItems(cands, "星际穿越");
    const picked = pickTopStreamableCandidates(sorted, 5);
    console.log(JSON.stringify(picked.map(x => x.id)));
    """
    out = subprocess.check_output(["node", "-e", probe], text=True).strip()
    picked_ids = _json.loads(out)
    assert set(picked_ids) == {"r_terminal", "r_nosivid"}
    assert "r_doc20" not in picked_ids and "r_diy" not in picked_ids


def test_multi_torrent_swarm_race_discards_dead_magnet_and_preempts_old_queue(tmp_path):
    seed_dir = tmp_path / "seed_race"
    seed_dir.mkdir()
    src_mkv = seed_dir / "Feature.2014.2160p.mkv"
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
            "color=c=black:s=1280x720:d=4:r=24",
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

    dead_mag_old = "magnet:?xt=urn:btih:3333333333333333333333333333333333333333"
    dead_mag = "magnet:?xt=urn:btih:1111111111111111111111111111111111111111"
    live_mag = f"{lt.make_magnet_uri(ti)}&x.pe=127.0.0.1:{seed_port}"

    app = create_preloader_app(
        tmp_path / "race_data",
        api_token="tok-race",
        media_secret="sec-race",
        start_daemons=True,
        enable_dht=False,
        listen_interfaces="127.0.0.1:0",
    )
    store: PreloadStore = app.state.store
    mgr: PreloadManager = app.state.manager
    hdrs = {"X-Preload-Token": "tok-race"}
    try:
        with TestClient(app) as client:
            # Queue an old background task first, then verify a new watch request immediately preempts it!
            r_old = client.post(
                "/api/preload/favorite",
                json={"title": "沙丘2", "magnet": dead_mag_old, "preempt": False},
                headers=hdrs,
            )
            old_id = r_old.json()["item"]["id"]
            assert old_id

            r_new = client.post(
                "/api/preload/favorite",
                json={
                    "title": "星际穿越",
                    "year": 2014,
                    "preempt": True,
                    "candidates": [
                        {"magnet": dead_mag, "release_name": "Dead.Torrent.2160p", "resolution": 2160},
                        {"magnet": live_mag, "release_name": "Live.Feature.2160p", "resolution": 2160},
                    ],
                },
                headers=hdrs,
            )
            new_id = r_new.json()["item"]["id"]
            assert new_id != old_id
            assert store.get_item(old_id)["status"] == "paused_idle"

            deadline = time.time() + 30.0
            won = None
            while time.time() < deadline:
                cur = store.get_item(new_id)
                if cur and cur["status"] == "ready":
                    won = cur
                    break
                time.sleep(0.4)

            assert won is not None, f"Race did not finish: {store.get_item(new_id)}"
            assert won["release_name"] == "Live.Feature.2160p"
            assert won["playable"] is True
    finally:
        mgr.stop()
        seeder.remove_torrent(seed_h)
