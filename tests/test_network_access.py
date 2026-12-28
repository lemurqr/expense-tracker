"""Private HTTPS and local access checks on the disposable PostgreSQL service."""

import re
import secrets

import pytest
from flask.testing import FlaskClient

from expense_tracker import create_app
from network_access import COOKIE
from tests.conftest import create_test_user


HOST = "tracker.example.ts.net"
URL = "https://" + HOST
SERVE = {
    "X-Forwarded-Host": HOST,
    "X-Forwarded-Proto": "https",
    "Tailscale-User-Login": "alex@example.com",
}


@pytest.fixture
def private(postgres_test_database, monkeypatch):
    monkeypatch.setenv("TAILSCALE_HOST", HOST)
    monkeypatch.setenv("TAILSCALE_ALLOWED_LOGINS", "alex@example.com,other@example.com")
    monkeypatch.setenv("SESSION_COOKIE_SECURE", "0")
    app = create_app({"TESTING": True, "SECRET_KEY": secrets.token_hex(32)})
    assert app.config["DB_DATABASE_NAME"] == "expense_tracker_test"
    return app


def test_private_https_login_and_logout(private):
    password = secrets.token_urlsafe(24)
    create_test_user(private, "household", password)
    browser = FlaskClient(private, private.response_class)
    login = browser.get("/login", base_url=URL, headers=SERVE)
    assert login.status_code == 200
    assert login.headers["Strict-Transport-Security"] == "max-age=86400"
    cookie = browser.get_cookie(COOKIE, domain=HOST)
    assert cookie.secure and cookie.http_only and cookie.same_site == "Lax"
    assert cookie.origin_only and cookie.path == "/"
    token = re.search(rb'name="_csrf" value="([^"]+)"', login.data).group(1).decode()
    data = {"username": "household", "password": password}
    assert browser.post("/login", base_url=URL, headers=SERVE, data=data).status_code == 400
    data["_csrf"] = token
    assert browser.post("/login", base_url=URL, headers={**SERVE, "Origin": "https://other.invalid"},
                        data=data).status_code == 403
    response = browser.post("/login", base_url=URL, headers={**SERVE, "Origin": URL}, data=data)
    assert response.status_code == 302 and response.location == "/dashboard"
    page = browser.get("/household", base_url=URL, headers=SERVE)
    assert page.status_code == 200 and b"Your role" in page.data
    assert browser.get("/household", base_url=URL, headers={
        **SERVE, "Tailscale-User-Login": "unlisted@example.com"
    }).status_code == 403
    token = re.search(rb'name="_csrf" value="([^"]+)"', page.data).group(1).decode()
    assert browser.post("/logout", base_url=URL, headers=SERVE, data={"_csrf": token}).status_code == 302
    assert browser.get("/household", base_url=URL, headers=SERVE).location == "/login"


def test_private_route_rejects_untrusted_requests_before_session(private):
    client = private.test_client()
    for override in (
        {"X-Forwarded-Proto": "http"}, {"X-Forwarded-Proto": "https,http"},
        {"Tailscale-Funnel-Request": "?1"}, {"X-Forwarded-Host": "other.example.ts.net"},
        {"Tailscale-User-Login": "alex@example.com.evil"},
        {"Tailscale-User-Login": "alex@example.com,other@example.com"},
    ):
        response = client.get("/login", base_url=URL, headers={**SERVE, **override})
        assert response.status_code == 403 and "Set-Cookie" not in response.headers
    for key in SERVE:
        headers = {k: v for k, v in SERVE.items() if k != key}
        assert client.get("/login", base_url=URL, headers=headers).status_code == 403
    assert client.get("/login", base_url="http://127.0.0.1:8000").status_code == 403
    assert client.get("/login", base_url="https://other.example.ts.net", headers=SERVE).status_code == 403
    assert client.get("/login", base_url=URL, headers={
        **SERVE, "Tailscale-User-Login": "other@example.com"
    }).status_code == 200


def test_internal_health_is_not_shared(private):
    client = private.test_client()
    assert client.get("/health/db", base_url=URL, headers=SERVE).status_code == 404
    assert client.get("/health/db", environ_overrides={"REMOTE_ADDR": "192.0.2.5"}).status_code == 404
    assert client.get("/health/db", base_url="http://127.0.0.1:8000").json["ok"]


def test_local_mode_does_not_accept_proxied_requests(postgres_test_database):
    app = create_app({"TESTING": True, "SECRET_KEY": "test", "TAILSCALE_HOST": "", "TAILSCALE_ALLOWED_LOGINS": ""})
    client = app.test_client()
    local = client.get("/login", base_url="http://127.0.0.1:8000")
    assert local.status_code == 200
    assert "Strict-Transport-Security" not in local.headers
    assert client.get("/login", base_url="http://192.0.2.10:8000").status_code == 403
    for name in ("X-Forwarded-Host", "X-Forwarded-Proto", "Tailscale-User-Login"):
        assert client.get("/login", headers={name: SERVE[name]}).status_code == 403
    assert client.get("/login", headers=SERVE).status_code == 403
    assert client.get("/login", base_url=URL, headers=SERVE).status_code == 403
