"""Read-only Tailscale Serve checks. Never enable sharing or modify the tailnet."""

import argparse
from http.client import HTTPSConnection, HTTPException
from http.cookies import SimpleCookie
import json
import ssl
import subprocess

from network_access import COOKIE, valid_host


def _status(*command):
    try:
        result = subprocess.run(["tailscale", *command, "--json"], check=True,
                                capture_output=True, timeout=15)
        value = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise RuntimeError("Cannot read local Tailscale status. Check the service and terminal permissions.") from None
    if value is None and command == ("serve", "status"):
        return {}
    if not isinstance(value, dict):
        raise RuntimeError("Unexpected Tailscale status format.")
    return value


def check_serve(expected_host=None):
    """Allow an unused HTTPS port for staged setup. Reject unexpected sharing."""
    state = _status("status")
    if state.get("BackendState") != "Running" or not (state.get("Self") or {}).get("Online"):
        raise RuntimeError("This device is not online in Tailscale.")
    host = state["Self"].get("DNSName", "").rstrip(".").lower()
    if not valid_host(host) or (expected_host and expected_host != host):
        raise RuntimeError("Check MagicDNS and the configured Tailscale hostname for this device.")
    config = _status("serve", "status")
    if any((config.get("AllowFunnel") or {}).values()):
        raise RuntimeError("Public Funnel is enabled on this device. Review the sharing configuration.")
    # Only certify the single background HTTPS listener documented for this PC.
    if config.get("Foreground") or config.get("Services"):
        raise RuntimeError("Additional Tailscale routes need manual review before setup.")
    tcp, web = config.get("TCP") or {}, config.get("Web") or {}
    if not tcp and not web:
        return host, False
    site = host + ":443"
    if (set(tcp) != {"443"} or tcp["443"] != {"HTTPS": True} or set(web) != {site}):
        raise RuntimeError("Unexpected Serve listener. Do not replace an existing service.")
    handlers = web[site].get("Handlers") or {}
    if set(handlers) != {"/"} or handlers["/"].get("Proxy") not in (
            "http://127.0.0.1:8000", "http://127.0.0.1:8000/"):
        raise RuntimeError("Expected one root proxy to http://127.0.0.1:8000.")
    return host, True


def check_https(host):
    """Check the real certificate and login response without credentials or redirects."""
    if not valid_host(host):
        raise RuntimeError("Provide the full machine.tailnet.ts.net hostname without a URL or port.")
    conn = HTTPSConnection(host, timeout=15, context=ssl.create_default_context())
    try:
        conn.request("GET", "/login")
        response = conn.getresponse()
        cookies = SimpleCookie(response.getheader("Set-Cookie", ""))
        session = cookies.get(COOKIE)
        if (response.status != 200 or b'name="_csrf"' not in response.read(65536)
                or not session or not session["secure"] or not session["httponly"]
                or session["domain"] or session["path"] != "/" or session["samesite"].lower() != "lax"
                or response.getheader("Strict-Transport-Security") != "max-age=86400"):
            raise RuntimeError("Expected a protected login page. Check the Serve route and allowed user.")
    except (OSError, HTTPException):
        raise RuntimeError("HTTPS verification failed. Check Tailscale connectivity, DNS and certificate.") from None
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", metavar="HOST", help="Check HTTPS from an authorized device")
    args = parser.parse_args()
    try:
        if args.probe:
            check_https(args.probe)
            print("Verified TLS, login page and secure session cookie.")
        else:
            host, ready = check_serve()
            print("Device hostname:", host)
            print("Private HTTPS route configured." if ready else "No Serve route. HTTPS is not active.")
    except RuntimeError as exc:
        raise SystemExit(str(exc)) from None


if __name__ == "__main__":
    main()
