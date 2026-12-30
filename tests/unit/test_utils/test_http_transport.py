import ssl
from pathlib import Path

from utils.http_transport import (
    HttpTlsConfig,
    HttpTransportConfig,
    build_aiohttp_request_kwargs,
    build_ca_bundle_with_extra_certificate,
    build_httpx_client_kwargs,
    build_requests_kwargs,
    create_requests_session,
    create_ssl_context,
    resolve_project_relative_path,
    resolve_proxy_settings,
    resolve_requests_verify,
    transport_config_from_source_config,
    urlopen_bytes,
)


def test_extra_ca_bundle_resolves_project_relative_path_from_other_cwd(
    monkeypatch,
    tmp_path,
):
    cert_path = "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt"
    monkeypatch.chdir(tmp_path)

    bundle = build_ca_bundle_with_extra_certificate(cert_path)

    assert bundle is not True
    assert Path(str(bundle)).exists()
    resolved_cert_path = resolve_project_relative_path(cert_path)
    assert resolved_cert_path.is_absolute()
    assert resolved_cert_path.read_text().strip() in Path(str(bundle)).read_text()


def test_create_requests_session_sets_shared_verify_policy():
    cert_path = "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt"
    tls_config = HttpTlsConfig(source_name="swsresearch", extra_ca_cert_path=cert_path)

    session = create_requests_session(tls_config=tls_config)

    assert session.verify is not True
    assert Path(str(session.verify)).exists()


def test_swsresearch_source_uses_known_extra_ca_by_default():
    verify = resolve_requests_verify(HttpTlsConfig(source_name="swsresearch"))

    assert verify is not True
    assert Path(str(verify)).exists()


def test_create_ssl_context_uses_extra_ca_bundle():
    cert_path = "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt"
    tls_config = HttpTlsConfig(source_name="hkex", extra_ca_cert_path=cert_path)

    context = create_ssl_context(tls_config)

    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_REQUIRED


def test_urlopen_bytes_passes_shared_ssl_context(monkeypatch):
    captured = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return b"ok"

    def fake_urlopen(request, *, timeout, context):
        captured["timeout"] = timeout
        captured["context"] = context
        captured["headers"] = dict(request.header_items())
        return _Response()

    monkeypatch.setattr("utils.http_transport.urllib.request.urlopen", fake_urlopen)
    cert_path = "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt"

    payload = urlopen_bytes(
        "https://example.test/file",
        timeout_sec=3.0,
        user_agent="QuoteTest",
        tls_config=HttpTlsConfig(source_name="hkex", extra_ca_cert_path=cert_path),
    )

    assert payload == b"ok"
    assert captured["timeout"] == 3.0
    assert isinstance(captured["context"], ssl.SSLContext)
    assert captured["headers"]["User-agent"] == "QuoteTest"


def test_http_transport_config_unifies_requests_httpx_and_aiohttp_kwargs():
    cert_path = "config/certs/geotrust_g2_tls_cn_rsa4096_sha256_2022_ca1.crt"
    config = transport_config_from_source_config(
        "swsresearch",
        {
            "tls": {"extra_ca_cert_path": cert_path, "allow_insecure": False},
            "timeout_sec": 20,
            "connect_timeout_sec": 5,
            "read_timeout_sec": 15,
            "proxy_url": "http://proxy.local:8080",
            "headers": {"User-Agent": "QuoteAgent/1.0"},
        },
    )

    assert isinstance(config, HttpTransportConfig)
    assert resolve_proxy_settings(config) == {
        "http": "http://proxy.local:8080",
        "https": "http://proxy.local:8080",
    }

    req_kwargs = build_requests_kwargs(config)
    assert req_kwargs["verify"] is not True
    assert Path(str(req_kwargs["verify"])).exists()
    assert req_kwargs["timeout"] == (5.0, 15.0)
    assert req_kwargs["proxies"] == {
        "http": "http://proxy.local:8080",
        "https": "http://proxy.local:8080",
    }
    assert req_kwargs["headers"] == {"User-Agent": "QuoteAgent/1.0"}

    httpx_kwargs = build_httpx_client_kwargs(config)
    assert httpx_kwargs["verify"] == req_kwargs["verify"]
    assert httpx_kwargs["proxy"] == "http://proxy.local:8080"
    assert httpx_kwargs["headers"] == {"User-Agent": "QuoteAgent/1.0"}
    assert httpx_kwargs["timeout"] is not None

    aiohttp_kwargs = build_aiohttp_request_kwargs(config)
    assert isinstance(aiohttp_kwargs["ssl"], ssl.SSLContext)
    assert aiohttp_kwargs["proxy"] == "http://proxy.local:8080"
    assert aiohttp_kwargs["headers"] == {"User-Agent": "QuoteAgent/1.0"}
    assert aiohttp_kwargs["timeout_seconds"] == 20.0


def test_http_transport_module_avoids_eager_aiohttp_and_httpx_imports():
    import subprocess
    import sys

    code = (
        "import sys, utils.http_transport; "
        "banned = [m for m in ('aiohttp', 'httpx') if m in sys.modules]; "
        "assert not banned, f'unexpected eager imports: {banned}'"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout
