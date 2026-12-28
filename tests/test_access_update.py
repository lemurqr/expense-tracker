"""Offline configuration checks with simulated Tailscale and HTTPS responses."""

import unittest
from unittest.mock import patch

from network_access import COOKIE, HOST_KEY, LOGIN_KEY, access_settings
from scripts import check_tailscale as check
from scripts.deploy_update import check_network


HOST = "tracker.example.ts.net"
LOGIN = "alex@example.com"
STATE = {"BackendState": "Running", "Self": {"DNSName": HOST + ".", "Online": True}}
SITE = HOST + ":443"
ROUTE = {
    "TCP": {"443": {"HTTPS": True}},
    "Web": {SITE: {"Handlers": {"/": {"Proxy": "http://127.0.0.1:8000"}}}},
}
PORT = {"host_ip": "127.0.0.1", "target": 8000, "published": "8000", "protocol": "tcp"}


class AccessChecks(unittest.TestCase):
    def test_incomplete_or_unsafe_configuration_fails(self):
        for host, logins in ((HOST, ""), ("", LOGIN), ("*.example.ts.net", LOGIN),
                             (HOST + ".evil", LOGIN), ("https://" + HOST, LOGIN),
                             (HOST, "*"), (HOST, LOGIN + ",")):
            with self.assertRaises(RuntimeError):
                access_settings({HOST_KEY: host, LOGIN_KEY: logins})

    def test_serve_is_read_only_and_requires_exact_device(self):
        with patch.object(check, "_status", side_effect=[STATE, ROUTE, STATE, {}, STATE]) as status:
            self.assertEqual(check.check_serve(HOST), (HOST, True))
            self.assertEqual(check.check_serve(), (HOST, False))
            with self.assertRaises(RuntimeError):
                check.check_serve("other.example.ts.net")
            self.assertTrue(all(c.args in (("status",), ("serve", "status")) for c in status.call_args_list))

    def test_public_or_conflicting_routes_are_blocked(self):
        for change in (
            {"AllowFunnel": {SITE: True}}, {"TCP": {"443": {"HTTP": True}}},
            {"Web": {SITE: {"Handlers": {"/": {"Proxy": "http://127.0.0.1:9999"}}}}},
            {"Web": {"other.example.ts.net:443": ROUTE["Web"][SITE]}},
            {"Foreground": {"active": ROUTE}}, {"Services": {"svc:test": ROUTE}},
        ):
            with patch.object(check, "_status", side_effect=[STATE, {**ROUTE, **change}]):
                with self.assertRaises(RuntimeError):
                    check.check_serve(HOST)

    def test_compose_rejects_port_or_identity_changes(self):
        settings = f"{HOST_KEY}={HOST}\r\n{LOGIN_KEY}={LOGIN}\r\n".encode()
        web = {"ports": [PORT], "environment": {HOST_KEY: HOST, LOGIN_KEY: LOGIN}}
        check_network({}, web, settings)
        for db, change in (({"ports": [5432]}, {}), ({}, {"network_mode": "host"}),
                           ({}, {"ports": [{**PORT, "host_ip": "0.0.0.0"}]}),
                           ({}, {"ports": [PORT, PORT]}), ({}, {"environment": {}})):
            with self.assertRaises(RuntimeError):
                check_network(db, {**web, **change}, settings)

    def test_probe_uses_verified_tls_and_never_follows_redirects(self):
        with patch.object(check, "HTTPSConnection") as https:
            conn = https.return_value
            response = conn.getresponse.return_value
            response.status = 200
            response.read.return_value = b'<input name="_csrf">'
            headers = {"Strict-Transport-Security": "max-age=86400",
                       "Set-Cookie": f"{COOKIE}=test; Secure; HttpOnly; Path=/; SameSite=Lax"}
            response.getheader.side_effect = headers.get
            check.check_https(HOST)
            self.assertTrue(https.call_args.kwargs["context"].check_hostname)
            conn.request.assert_called_once_with("GET", "/login")
            for status in (302, 403, 200):
                response.status = status
                if status == 200:
                    headers["Set-Cookie"] = f"{COOKIE}=test; HttpOnly; Path=/; SameSite=Lax"
                with self.assertRaises(RuntimeError):
                    check.check_https(HOST)
            self.assertEqual(conn.request.call_count, 4)
