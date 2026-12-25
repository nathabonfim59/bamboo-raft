"""Unit tests of the memory and connection budget filters.

Standard library only: python3 tests/test_filters_budget.py
"""

import pathlib
import sys
import unittest

sys.path.insert(
    0, str(pathlib.Path(__file__).resolve().parent.parent / "filter_plugins")
)

import bbraft_server_budget_filters as f  # noqa: E402

# Peak RSS of a bbraft-server with every role, in MiB, for 1 / 4 / 8 nodes
# (measured 2026-12-14: 8 CPUs, 16 commands per node that write incompressible
# output as fast as they can, one run each). Every size was measured once.
MEASURED = {
    "idle": (31, 33, 35),
    "collecting": (129, 209, 340),
    "object store hangs for 100 s": (140, 271, 357),
    "catching up": (150, 285, 431),
    "collecting plus 32 sync answers of 8 MiB": (413, 583, 914),
}
NODES = (1, 4, 8)
# Sync answers alone, no collector, whatever the node count.
SYNC_ONLY = 460
DEFAULT_SYNC_MIB = 256  # config.DefaultSyncMemoryMiB, the budget of the runs


class Memory(unittest.TestCase):
    def test_gomemlimit_is_at_or_above_every_measured_point(self):
        for name, peaks in MEASURED.items():
            for nodes, peak in zip(NODES, peaks):
                with self.subTest(row=name, nodes=nodes):
                    got = f.bbraft_memory_defaults(nodes, DEFAULT_SYNC_MIB)
                    self.assertGreaterEqual(got["gomemlimit_mib"], peak)
        for nodes in NODES:
            with self.subTest(row="sync answers alone", nodes=nodes):
                got = f.bbraft_memory_defaults(nodes, DEFAULT_SYNC_MIB)
                self.assertGreaterEqual(got["gomemlimit_mib"], SYNC_ONLY)

    def test_memory_max_is_above_the_go_limit(self):
        for nodes in (1, 2, 4, 8, 16, 100):
            for sync in (16, 256, 1024):
                with self.subTest(nodes=nodes, sync=sync):
                    got = f.bbraft_memory_defaults(nodes, sync)
                    self.assertGreaterEqual(
                        got["memory_max_mib"] * 4, got["gomemlimit_mib"] * 5
                    )
                    self.assertEqual(got["gomemlimit_mib"] % 64, 0)
                    self.assertEqual(got["memory_max_mib"] % 64, 0)

    def test_grows_with_nodes_and_sync_budget(self):
        last = 0
        for nodes in range(1, 40):
            now = f.bbraft_memory_defaults(nodes, DEFAULT_SYNC_MIB)["gomemlimit_mib"]
            self.assertGreaterEqual(now, last)
            last = now
        last = 0
        for sync in range(16, 2048, 16):
            now = f.bbraft_memory_defaults(4, sync)["gomemlimit_mib"]
            self.assertGreaterEqual(now, last)
            last = now

    def test_defaults_documented(self):
        # docs/deploy.md and the role README quote these.
        self.assertEqual(
            f.bbraft_memory_defaults(4, 256),
            {"gomemlimit_mib": 896, "memory_max_mib": 1152},
        )
        self.assertEqual(
            f.bbraft_memory_defaults(1, 256),
            {"gomemlimit_mib": 768, "memory_max_mib": 960},
        )
        self.assertEqual(
            f.bbraft_memory_defaults(8, 256),
            {"gomemlimit_mib": 1024, "memory_max_mib": 1280},
        )

    def test_rejects_bad_numbers(self):
        for nodes, sync in ((0, 256), (1, 0), (True, 256), (1.5, 256), ("x", 256), (1, "")):
            with self.subTest(nodes=nodes, sync=sync):
                with self.assertRaises(ValueError):
                    f.bbraft_memory_defaults(nodes, sync)


ALL = ["api", "lifecycle", "nodehub", "webhooks", "logs"]


class Connections(unittest.TestCase):
    def totals(self, budget):
        return {e["role"]: e["total"] for e in budget["roles"]}

    def test_every_role_at_eight_cpus(self):
        b = f.bbraft_connection_budget(ALL + ["edge"], 8)
        self.assertEqual(
            self.totals(b),
            {
                "api": 8 + 8 + 2,
                "lifecycle": 8 + 18 + 3 + 48,
                "nodehub": 8,
                "edge": 8 + 1,
                "webhooks": 8 + 2,
                "logs": 32 + 4 + 4,
            },
        )
        self.assertEqual(b["total"], 18 + 77 + 8 + 9 + 10 + 40)

    def test_lifecycle_guards_are_forty_eight(self):
        self.assertEqual(
            f.ROLES["lifecycle"]["dedicated"]["sandbox guards"], 2 + 32 + 8 + 4 + 1 + 1
        )

    def test_acme_adds_two_to_the_edge(self):
        plain = f.bbraft_connection_budget(["edge"], 4)
        acme = f.bbraft_connection_budget(["edge"], 4, acme=True)
        self.assertEqual(acme["total"] - plain["total"], 2)

    def test_pool_is_at_least_four(self):
        self.assertEqual(f.bbraft_connection_budget(["nodehub"], 1)["total"], 4)
        self.assertEqual(f.bbraft_connection_budget(["nodehub"], 4)["total"], 4)
        self.assertEqual(f.bbraft_connection_budget(["nodehub"], 64)["total"], 64)

    def test_logs_alone_is_forty_at_any_cpu_count(self):
        for cpus in (1, 8, 64):
            self.assertEqual(f.bbraft_connection_budget(["logs"], cpus)["total"], 40)

    def test_pool_max_conns_wins_for_every_pool_logs_included(self):
        b = f.bbraft_connection_budget(ALL, 64, pool_max_conns=6)
        self.assertEqual(
            self.totals(b),
            {
                "api": 6 + 6 + 2,
                "lifecycle": 6 + 6 + 51,
                "nodehub": 6,
                "webhooks": 6 + 2,
                "logs": 6 + 6 + 4,
            },
        )

    def test_url_pool_max_conns(self):
        pg = "postgresql://u:p@127.0.0.1:5432/bbraft"
        self.assertIsNone(f.bbraft_url_pool_max_conns(pg))
        self.assertIsNone(f.bbraft_url_pool_max_conns(pg + "?sslmode=disable"))
        self.assertEqual(f.bbraft_url_pool_max_conns(pg + "?pool_max_conns=12"), 12)
        self.assertEqual(
            f.bbraft_url_pool_max_conns(pg + "?sslmode=disable&pool_max_conns=3"), 3
        )
        for bad in ("0", "-1", "x", "1.5", ""):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError) as cm:
                    f.bbraft_url_pool_max_conns(pg + "?pool_max_conns=" + bad)
                self.assertNotIn("p@", str(cm.exception))

    def test_unknown_role_and_bad_cpus(self):
        with self.assertRaises(ValueError):
            f.bbraft_connection_budget(["nope"], 4)
        for cpus in (0, -1, "x", 1.5, True):
            with self.subTest(cpus=cpus):
                with self.assertRaises(ValueError):
                    f.bbraft_connection_budget(ALL, cpus)

    def test_fits_uses_usable_connections_and_other_clients(self):
        b = f.bbraft_connection_budget(["logs"], 8)  # 40
        self.assertTrue(f.bbraft_connection_fits(b, 43, 3, 0))
        self.assertFalse(f.bbraft_connection_fits(b, 42, 3, 0))
        self.assertFalse(f.bbraft_connection_fits(b, 43, 3, 1))
        self.assertTrue(f.bbraft_connection_fits(b, 100, 3, 10))

    def test_default_postgresql_does_not_fit_every_role(self):
        b = f.bbraft_connection_budget(ALL + ["edge"], 8)
        self.assertFalse(f.bbraft_connection_fits(b, 100, 3, 0))
        self.assertTrue(f.bbraft_connection_fits(b, 200, 3, 0))

    def test_message_names_every_role_the_total_and_the_way_out(self):
        b = f.bbraft_connection_budget(ALL, 8)
        msg = f.bbraft_connection_message(b, 100, 3, 0)
        for role in ALL:
            self.assertIn(f"  {role}: ", msg)
        self.assertIn(str(b["total"]), msg)
        self.assertIn("allows 97", msg)
        self.assertIn("max_connections", msg)
        self.assertIn("pool_max_conns", msg)


class ServiceFile(unittest.TestCase):
    def test_full_url(self):
        text = f.bbraft_pg_service_file(
            "postgresql://bbraft:p%40ss%3Aword@127.0.0.1:5433/bbraft"
            "?sslmode=disable&pool_max_conns=4&search_path=x"
        )
        self.assertEqual(
            text,
            "[bbraft]\nhost=127.0.0.1\nport=5433\nuser=bbraft\n"
            "password=p@ss:word\ndbname=bbraft\nsslmode=disable\n",
        )

    def test_defaults_and_ipv6_and_socket(self):
        self.assertEqual(
            f.bbraft_pg_service_file("postgres://u@[::1]/db"),
            "[bbraft]\nhost=::1\nuser=u\ndbname=db\n",
        )
        self.assertEqual(
            f.bbraft_pg_service_file("postgres://u@/db?host=/var/run/postgresql"),
            "[bbraft]\nuser=u\ndbname=db\nhost=/var/run/postgresql\n",
        )

    def test_several_hosts(self):
        text = f.bbraft_pg_service_file("postgres://u:p@a.example.test:5432,b.example.test/db")
        self.assertIn("host=a.example.test,b.example.test\n", text)
        self.assertIn("port=5432,5432\n", text)

    def test_refuses_line_breaks_and_wrong_scheme(self):
        for bad in (
            "postgres://u:a%0Ab@h/db",
            "postgres://u:a%0Db@h/db",
            "postgres://u:a%00b@h/db",
            "mysql://u@h/db",
            "http://u@h/db",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError) as cm:
                    f.bbraft_pg_service_file(bad)
                self.assertNotIn("a%0", str(cm.exception))


class IntIn(unittest.TestCase):
    def test_accepts(self):
        self.assertEqual(f.bbraft_int_in(5, 1, 10), 5)
        self.assertEqual(f.bbraft_int_in("5", 1, 10), 5)
        self.assertEqual(f.bbraft_int_in("-1", -1, 10), -1)
        self.assertEqual(f.bbraft_int_in(0, -1, 10), 0)

    def test_rejects(self):
        for value, low, high in (
            (0, 1, 10),
            (11, 1, 10),
            ("-1", 0, 10),
            ("+1", 0, 10),
            ("1.0", 0, 10),
            (1.0, 0, 10),
            (True, 0, 10),
            ("", 0, 10),
            (None, 0, 10),
            ("٣", 0, 10),
            (" 1", 0, 10),
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    f.bbraft_int_in(value, low, high)


if __name__ == "__main__":
    unittest.main()
