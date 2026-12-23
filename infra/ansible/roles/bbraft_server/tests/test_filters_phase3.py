"""Unit tests of the filters behind the edge and rate limit checks.

Standard library only: python3 tests/test_filters_phase3.py
"""

import pathlib
import sys
import unittest

sys.path.insert(
    0, str(pathlib.Path(__file__).resolve().parent.parent / "filter_plugins")
)

import bbraft_server_filters as filters  # noqa: E402


class Phase3Filters(unittest.TestCase):
    def check(self, func, accepted, rejected):
        for value in accepted:
            with self.subTest(filter=func.__name__, accepted=value):
                self.assertIs(func(value), True)
        for value in rejected:
            with self.subTest(filter=func.__name__, rejected=value):
                self.assertIs(func(value), False)

    def test_dns_name(self):
        longest = ".".join(["a" * 63, "b" * 63, "c" * 61])  # 189 characters
        self.check(
            filters.bbraft_dns_name_valid,
            ["on.example.com", "a.b", "x-1.example.test", longest],
            [
                "",
                "localhost",
                "On.example.com",
                "*.example.com",
                "example.com.",
                "example..com",
                "-a.example.com",
                "a-.example.com",
                "a_b.example.com",
                "https://example.com",
                "example.com:443",
                "203.0.113.7",
                "a" * 64 + ".example.com",
                longest + "c",
                "exämple.com",
                None,
                5,
            ],
        )

    def test_listen(self):
        self.check(
            filters.bbraft_is_listen,
            [":443", "127.0.0.1:8443", "[::1]:8443", "localhost:80"],
            ["", "443", "::1:8443", "host.example.com:443", ":0", ":65536"],
        )
        self.assertEqual(filters.bbraft_listen_port("[::]:443"), 443)

    def test_positive_int(self):
        self.check(
            filters.bbraft_is_positive_int,
            [1, "1", 65536],
            [0, -1, "", "1.5", "1e3", " 1", True, 1.0, None],
        )

    def test_http_url(self):
        self.check(
            filters.bbraft_is_http_url,
            ["http://127.0.0.1:8055", "https://dns.example.test/base"],
            ["", "dns.example.test", "ftp://x", "http://u:p@x", "http://x?q=1", None],
        )

    def test_acme_directory(self):
        self.check(
            filters.bbraft_acme_directory_valid,
            ["https://acme.example.test/directory", "https://127.0.0.1:14000/dir"],
            [
                "",
                "http://acme.example.test/directory",
                "https:///directory",
                "https://user@acme.example.test/",
                "https://acme.example.test/#frag",
                "https://acme.example.test:port/",
                "https://acme.example.test/a b",
                "https://acme.example.test/%zz",
                "https://[::1/",
                None,
            ],
        )

    def test_email(self):
        self.check(
            filters.bbraft_email_valid,
            ["admin@example.com"],
            ["", "admin", "@example.com", "admin@", "a b@example.com", "<a@b>", "a@b,c@d"],
        )

    def test_nameservers(self):
        self.check(
            filters.bbraft_nameservers_valid,
            [
                "",
                "ns.example.com",
                "203.0.113.53:53",
                "203.0.113.53, [2001:db8::53]:53",
                "2001:db8::53",
                "a.example.com,,b.example.com",
            ],
            [":53", "ns.example.com:0", "ns.example.com:x", "ns/1", "ns one", "a\nb", None],
        )

    def test_cidr_list(self):
        self.check(
            filters.bbraft_cidr_list_valid,
            [[], ["203.0.113.0/24"], ["203.0.113.7/24", "2001:db8::/32", "0.0.0.0/0"]],
            [
                "203.0.113.0/24",
                ["203.0.113.7"],
                ["203.0.113.0/33"],
                ["203.0.113.0/024"],
                ["203.0.113.0/255.255.255.0"],
                ["fe80::1%eth0/64"],
                ["example.com/24"],
                [""],
                [5],
                None,
            ],
        )


if __name__ == "__main__":
    unittest.main()
