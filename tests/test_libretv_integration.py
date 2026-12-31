import hashlib
import hmac
import json
import subprocess
import time
from pathlib import Path

from fastapi.testclient import TestClient

from cinebridge.app import create_app

MAG_DUNE = "magnet:?xt=urn:btih:e170eb0bf3fe7b8f840cc4a5706aa0d79e1d67d3"


def _sign_ltv_session(password: str, expires_ms: int, proxy_secret: str = "") -> str:
    secret = proxy_secret or hashlib.sha256(
        f"{password}:libretv::session-salt".encode("utf-8")
    ).hexdigest()
    payload = str(expires_ms)
    sig = hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}"


def test_libretv_sso_cookie_and_shared_password_and_shortcut_key(tmp_path, monkeypatch):
    monkeypatch.setenv("CUE_SHARED_PASSWORD", "vince-secret")
    monkeypatch.setenv("CUE_INTERNAL_TOKEN", "internal-bridge-tok")
    monkeypatch.setenv("CUE_HOST_HOME_URL", "/")

    app = create_app(tmp_path, worker=False, use_default_source=False)
    app.state.store.cache_resource(
        {
            "title": "沙丘2",
            "name": "Dune.Part.Two.2024.2160p.UHD.BluRay",
            "year": 2024,
            "resolution": 2160,
            "magnet": MAG_DUNE,
            "size": 50_000_000_000,
            "format": "magnet",
        },
        "import",
    )

    ext_headers = {"Host": "147-224-221-113.nip.io", "X-Forwarded-For": "203.0.113.10"}
    client = TestClient(app)

    # 1) Unauthenticated external request sees login prompt (401, NOT 403 locked-out) because CUE_SHARED_PASSWORD is set
    r_unauth = client.get("/api/cue/state", headers=ext_headers)
    assert r_unauth.status_code == 401
    assert r_unauth.json()["password_configured"] is True

    # 2) Valid LibreTV ltv_session cookie grants seamless SSO without extra Cue login
    valid_cookie = _sign_ltv_session("vince-secret", int((time.time() + 3600) * 1000))
    r_sso = client.get(
        "/api/cue/state",
        headers={**ext_headers, "Cookie": f"ltv_session={valid_cookie}"},
    )
    assert r_sso.status_code == 200
    st = r_sso.json()
    assert st["sso_authenticated"] is True
    assert st["host_home_url"] == "/"
    assert len(st["shortcut_key"]) == 24

    # 3) Expired or wrong-secret ltv_session cookie is rejected
    expired_cookie = _sign_ltv_session("vince-secret", int((time.time() - 10) * 1000))
    assert (
        client.get(
            "/api/cue/state",
            headers={**ext_headers, "Cookie": f"ltv_session={expired_cookie}"},
        ).status_code
        == 401
    )
    tampered_cookie = _sign_ltv_session("wrong-pw", int((time.time() + 3600) * 1000))
    assert (
        client.get(
            "/api/cue/state",
            headers={**ext_headers, "Cookie": f"ltv_session={tampered_cookie}"},
        ).status_code
        == 401
    )

    # 4) Internal bridge token grants authenticated access for LibreTV backend proxy (/api/search and /api/cue/search)
    r_int = client.get(
        "/api/cue/search?q=沙丘2",
        headers={**ext_headers, "X-Cue-Internal-Token": "internal-bridge-tok"},
    )
    assert r_int.status_code == 200
    assert len(r_int.json()["items"]) == 1

    # 4b) Logging in via Cue /api/auth/login mints BOTH cue_remote_session AND ltv_session for unified single-origin SSO!
    r_login = client.post(
        "/api/auth/login",
        json={"password": "vince-secret"},
        headers=ext_headers,
    )
    assert r_login.status_code == 200
    set_cookies = r_login.headers.get_list("set-cookie")
    assert any("cue_remote_session=" in sc for sc in set_cookies)
    assert any("ltv_session=" in sc for sc in set_cookies)

    # 5) External iPhone Shortcut works with derived shortcut_key AND with shared password
    sk = st["shortcut_key"]
    r_sc_key = client.post(
        f"/api/cue/shortcut?format=text&key={sk}",
        json={"query": "沙丘2"},
        headers=ext_headers,
    )
    assert r_sc_key.status_code == 200
    assert MAG_DUNE in r_sc_key.text

    r_sc_pw = client.post(
        "/api/cue/shortcut?format=text&key=vince-secret",
        json={"query": "沙丘2"},
        headers=ext_headers,
    )
    assert r_sc_pw.status_code == 200
    assert MAG_DUNE in r_sc_pw.text


def test_frontend_subpath_shortcut_url_with_key():
    js_src = (Path(__file__).resolve().parents[1] / "cinebridge" / "static" / "app.js").read_text(
        encoding="utf-8"
    )
    start_idx = js_src.index("function isLoopbackHost(")
    end_idx = js_src.index("function snapshotSettingsFormDrafts(")
    snippet = js_src[start_idx:end_idx]

    probe_script = f"""
    let window = {{ location: {{ hostname: "147-224-221-113.nip.io", origin: "https://147-224-221-113.nip.io", pathname: "/cue/" }} }};
    {snippet}
    const out1 = resolveLanShortcutUrl({{ lan_url: "", shortcut_key: "abc123key" }});
    const out2 = resolveLanShortcutUrl({{ lan_url: "" }});
    console.log(JSON.stringify([out1, out2]));
    """
    proc = subprocess.run(["node", "-e", probe_script], capture_output=True, text=True, check=True)
    assert json.loads(proc.stdout.strip()) == [
        "https://147-224-221-113.nip.io/cue/api/cue/shortcut?key=abc123key",
        "https://147-224-221-113.nip.io/cue/api/cue/shortcut",
    ]
