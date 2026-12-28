"""Local-only access or private HTTPS through Tailscale Serve on this PC."""

import re


HOST_KEY = "TAILSCALE_HOST"
LOGIN_KEY = "TAILSCALE_ALLOWED_LOGINS"
COOKIE = "__Host-expense_session"
_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_HOST = re.compile(rf"{_LABEL}\.{_LABEL}\.ts\.net")
_LOGIN = re.compile(r"[a-z0-9][a-z0-9._+@-]{0,253}")
_LOOPBACK = re.compile(r"(?:127\.0\.0\.1|localhost|\[::1\])(?::[0-9]{1,5})?")


def valid_host(value):
    return bool(_HOST.fullmatch(value))


def access_settings(settings):
    host = settings.get(HOST_KEY, "").lower()
    allowed = settings.get(LOGIN_KEY, "").lower()
    if host == allowed == "":
        return "", frozenset()
    logins = frozenset(value.strip() for value in allowed.split(","))
    if not valid_host(host) or not all(_LOGIN.fullmatch(value) for value in logins):
        raise RuntimeError("Set a machine.tailnet.ts.net hostname and explicit Tailscale logins together, or omit both.")
    return host, logins


def install_access_policy(app):
    # Keep settings validation usable by the host-side deployment tools without Flask.
    from flask import g, request

    host, logins = access_settings(app.config)
    if host:
        app.config.update(
            SESSION_COOKIE_SECURE=True, SESSION_COOKIE_NAME=COOKIE,
            SESSION_COOKIE_PATH="/", SESSION_COOKIE_DOMAIN=None,
        )

    @app.before_request
    def restrict_access():
        # Serve preserves Host and overwrites the identity and proxy headers.
        # This relies on the loopback-only Docker binding. Still require app login.
        headers = request.headers
        authority = headers.get("Host", "").lower()
        local = _LOOPBACK.fullmatch(authority)
        # Ignore X-Forwarded-For for authentication and source rate limiting.
        # Serve always supplies the forwarded host and protocol for HTTPS.
        forwarded = any(name in headers for name in (
            "Forwarded", "X-Forwarded-Host", "X-Forwarded-Proto",
            "Tailscale-User-Login", "Tailscale-Funnel-Request",
        ))
        if request.endpoint == "db_health":
            if (not local or forwarded or "X-Forwarded-For" in headers
                    or request.remote_addr not in ("127.0.0.1", "::1")):
                return "Not found.", 404
            return None
        if not host:
            if not local or forwarded:
                return "Local access only.", 403
            return None

        if (authority not in (host, host + ":443")
                or headers.get("X-Forwarded-Host", "").lower() != authority
                or headers.get("X-Forwarded-Proto") != "https"
                or "Tailscale-Funnel-Request" in headers
                or headers.get("Tailscale-User-Login", "").lower() not in logins):
            return "Private HTTPS access required.", 403
        if request.method not in ("GET", "HEAD", "OPTIONS") and "Origin" in headers:
            if headers["Origin"].lower() not in ("https://" + host, "https://" + host + ":443"):
                return "Invalid origin.", 403
        g.private_https = True
        return None

    @app.after_request
    def private_headers(response):
        if getattr(g, "private_https", False):
            response.headers["Strict-Transport-Security"] = "max-age=86400"
        return response
