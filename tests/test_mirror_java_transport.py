"""Exercise real Java HTTP streams and malformed archive boundaries on loopback."""

from contextlib import contextmanager
from base64 import b64encode
from gzip import compress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import os
import shutil
import ssl
from stat import S_IFLNK
import subprocess
import sys
from threading import Thread
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo
from zlib import compress as deflate

import pytest

from fqdb.catalog.remote import MAX_CATALOG, MirrorRequestError, github_archive_reader, read_source, read_sources
from fqdb.util import FQDBError


@contextmanager
def server(response, *, tls=None):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def do_GET(self):
            status, headers, body = response(self.path, self.headers)
            self.send_response(status)
            if "Content-Length" not in headers:
                self.send_header("Content-Length", str(len(body)))
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            if body:
                self.wfile.write(body)
            if "Content-Length" in headers:
                self.close_connection = True

    http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if tls is not None:
        http.socket = tls.wrap_socket(http.socket, server_side=True)
    thread = Thread(target=http.serve_forever)
    thread.start()
    try:
        scheme = "https" if tls is not None else "http"
        yield f"{scheme}://127.0.0.1:{http.server_port}"
    finally:
        http.shutdown()
        http.server_close()
        thread.join()


def test_java_mirror_respects_conditional_cache_optional_and_redirect_behavior(data_root):
    payload = b'{"synthetic": true}'
    modified = "Wed, 01 Jan 2025 00:00:00 GMT"
    requests = []

    def response(path, headers):
        requests.append(path)
        if path == "/index.json":
            if headers.get("If-Modified-Since") == modified:
                return 304, {}, b""
            return 200, {"Last-Modified": modified, "Content-Encoding": "gzip"}, compress(payload)
        if path == "/only-not-modified.json":
            return 304, {}, b""
        if path == "/redirect.json":
            return 302, {"Location": "/redirect-target.json"}, b""
        if path == "/incomplete.json":
            return 200, {"Content-Length": "30"}, b"short"
        if path == "/nested.json":
            return 200, {"Content-Encoding": "identity, identity, identity"}, payload
        if path == "/encoded.json":
            return 200, {"Content-Encoding": "gzip, deflate"}, deflate(compress(payload))
        return 404, {}, b""

    with server(response) as address:
        cache = data_root / "synthetic-http-cache"
        assert read_source(address, "index.json", cache_dir=cache) == payload
        assert read_source(address, "index.json", cache_dir=cache) == payload
        assert read_source(address, "encoded.json") == payload
        with pytest.raises(FQDBError, match="encoding layers"):
            read_source(address, "nested.json")
        assert read_source(address, "missing.json", optional=True) is None
        with pytest.raises(FQDBError, match="missing.json.*404"):
            read_sources(address, ["index.json", "missing.json"], cache_dir=cache)
        with pytest.raises(FQDBError, match="304"):
            read_source(address, "only-not-modified.json")
        with pytest.raises(FQDBError, match="302"):
            read_source(address, "redirect.json")
        assert "/redirect-target.json" not in requests
        with pytest.raises(MirrorRequestError, match="declared length"):
            read_source(address, "incomplete.json")
        with pytest.raises(FQDBError, match="cannot embed credentials"):
            read_source(address.replace("http://", "http://synthetic-user:synthetic-key@"), "index.json")


@pytest.mark.parametrize("defect", ["duplicate", "symlink", "checksum", "large"])
def test_java_mirror_archive_rejects_invalid_members_without_extracting_files(defect):
    archive_bytes = BytesIO()
    with ZipFile(archive_bytes, "w") as archive:
        archive.writestr("repo-ref/catalog/index.json", b"root")
        candidate = ZipInfo("repo-ref/catalog/labels.json")
        if defect == "symlink":
            candidate.create_system = 3
            candidate.external_attr = (S_IFLNK | 0o777) << 16
        if defect == "large":
            candidate.compress_type = ZIP_DEFLATED
            archive.writestr(candidate, b"x" * (MAX_CATALOG + 1))
        else:
            candidate.compress_type = ZIP_STORED
            archive.writestr(candidate, b"unique synthetic archive payload")
        if defect == "duplicate":
            with pytest.warns(UserWarning, match="Duplicate name"):
                archive.writestr(candidate, b"another member")
    contents = archive_bytes.getvalue()
    if defect == "checksum":
        contents = contents.replace(b"unique synthetic archive payload", b"UNIQUE synthetic archive payload")
    expected = {
        "duplicate": "duplicate",
        "symlink": "Invalid GitHub archive member",
        "checksum": "checksum",
        "large": "exceed size limit",
    }[defect]
    with server(lambda _path, _headers: (200, {}, contents)) as address:
        with github_archive_reader(address + "/archive", "repo-ref/catalog/") as reader:
            assert reader("README.md", optional=True) is None
            assert reader("index.json") == b"root"
            with pytest.raises(FQDBError, match=expected):
                reader.many(["labels.json"])


def test_java_mirror_uses_configured_authenticated_http_proxy():
    token = "Basic " + b64encode(b"synthetic-user:synthetic-password").decode()
    requests = []

    def response(path, headers):
        requests.append((path, headers.get("Authorization")))
        if headers.get("Proxy-Authorization") != token:
            return 407, {"Proxy-Authenticate": 'Basic realm="synthetic"'}, b""
        return 200, {}, b'{"synthetic": true}'

    with server(response) as proxy:
        configured = proxy.replace("http://", "http://synthetic-user:synthetic-password@")
        env = dict(os.environ, FQDB_AUTOSTART="0", http_proxy=configured, HTTP_PROXY=configured,
                   no_proxy="", NO_PROXY="")
        result = subprocess.run([sys.executable, "-c", (
            "from fqdb.catalog.remote import read_source; "
            "assert read_source('http://203.0.113.22', 'index.json') == b'{\"synthetic\": true}'"
        )], env=env, capture_output=True, text=True, timeout=25)
        assert result.returncode == 0, result.stderr
        assert requests and all(path == "http://203.0.113.22/index.json" and auth is None
                                for path, auth in requests)


def test_java_mirror_uses_configured_ca_file(data_root):
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("OpenSSL is needed to issue the synthetic loopback certificate")
    cert, key = data_root / "synthetic-cert.pem", data_root / "synthetic-key.pem"
    subprocess.run([
        openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=SYNTHETIC mirror",
        "-addext", "subjectAltName=IP:127.0.0.1", "-days", "1", "-out", str(cert), "-keyout", str(key),
    ], capture_output=True, check=True, timeout=20)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(str(cert), str(key))
    with server(lambda _path, _headers: (200, {}, b"synthetic HTTPS response"), tls=tls) as address:
        env = dict(os.environ, FQDB_AUTOSTART="0", SSL_CERT_FILE=str(cert), SSL_CERT_DIR="")
        result = subprocess.run([sys.executable, "-c", (
            "import sys; from fqdb.catalog.remote import read_source; "
            "assert read_source(sys.argv[1], 'index.json') == b'synthetic HTTPS response'"
        ), address], env=env, capture_output=True, text=True, timeout=25)
        assert result.returncode == 0, result.stderr
