"""Exercise the installed worker's public listener over loopback."""

import re

import httpx

from fqdb.service.client import Client


def test_spring_serves_workbench_assets_and_native_views_on_one_port(data_root):
    client = Client(data_root)
    endpoint, _ = client.open_gateway()
    try:
        with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=10) as http:
            assert http.get("/api/health").status_code == 401
            assert http.get("/", headers={"Origin": "https://example.invalid"}).status_code == 403
            assert http.get("/", headers={"Host": "example.invalid"}).status_code == 403
            root = http.get("/")
            assert root.is_success and "FreeQuantDB" in root.text
            assert root.headers["cache-control"] == "no-store"
            assets = set(re.findall(r'/static/assets/[a-z0-9-]+-[A-Z0-9]{8}\.(?:js|css)', root.text))
            assert 3 <= len(assets) <= 6
            js_path = next(path for path in assets if re.fullmatch(r"/static/assets/workbench-[A-Z0-9]{8}\.js", path))
            js = http.get(js_path, headers={"Accept-Encoding": "gzip"})
            assert js.status_code == 200 and js.headers["content-encoding"] == "gzip"
            assert js.headers["cache-control"] == "private, max-age=31536000, immutable"
            assert http.get(js_path, headers={"If-None-Match": js.headers["etag"]}).status_code == 304
            part = http.get(js_path, headers={"Range": "bytes=0-15"})
            assert part.status_code == 206 and part.content == js.content[:16]
            assert http.get("/static/app.js").headers["cache-control"] == "private, no-cache"
            assert http.get("/api/console/layout").json()["data_dir"] == str(data_root)
            assert http.get("/api/health").json()["status"] == "running"
            direct = http.post("/api/action/local_delete_preview", json={})
            proxied = http.post("/api/action/local_delete_preview", json={}, headers={"Via": "test-proxy"})
            assert proxied.status_code == direct.status_code == 400
            with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=10) as anonymous:
                assert anonymous.post("/api/action/local_delete_preview", json={},
                                      headers={"Via": "test-proxy"}).status_code == 401
    finally:
        client.call("shutdown")
