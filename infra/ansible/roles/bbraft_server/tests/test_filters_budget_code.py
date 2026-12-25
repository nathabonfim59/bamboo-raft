"""The connection budget at the figures the server's code needs.

The numbers themselves are in ../files/connections.json, which a test of
internal/server holds to the code; these cases hold the filter's arithmetic on
it to the totals that docs/server.md gives.
"""

from __future__ import annotations

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "filter_plugins"))

import bbraft_server_budget_filters as f  # noqa: E402

ALL = ["api", "lifecycle", "nodehub", "webhooks", "logs"]


class ConnectionsOfTheCode(unittest.TestCase):
    def totals(self, budget):
        return {e["role"]: e["total"] for e in budget["roles"]}

    def test_the_default_roles_at_eight_cpus_need_153(self):
        b = f.bbraft_connection_budget(ALL, 8)
        self.assertEqual(
            self.totals(b),
            {
                "api": 8 + 8 + 2,
                "lifecycle": 8 + 18 + 2 + 1 + 48,
                "nodehub": 8,
                "webhooks": 8 + 2,
                "logs": 32 + 4 + 4,
            },
        )
        self.assertEqual(b["total"], 153)

    def test_every_role_at_eight_cpus_with_the_edge(self):
        self.assertEqual(f.bbraft_connection_budget(ALL + ["edge"], 8)["total"], 162)
        self.assertEqual(
            f.bbraft_connection_budget(ALL + ["edge"], 8, acme=True)["total"], 164
        )

    def test_pool_max_conns_wins_for_the_stream_and_dispatch_pools_too(self):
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

    def test_the_detail_names_every_pool_and_connection(self):
        roles = f.bbraft_connection_budget(["api", "lifecycle"], 8)["roles"]
        self.assertEqual(
            [e["detail"] for e in roles],
            [
                "pools 8 + 8, 1 node change LISTEN, 1 event stream LISTEN",
                "pools 8 + 18, 2 job LISTEN, 1 agent command LISTEN, 48 sandbox guards",
            ],
        )

    def test_the_postgres_role_default_holds_a_sixteen_cpu_host_with_the_edge(self):
        b = f.bbraft_connection_budget(ALL + ["edge"], 16, acme=True)
        self.assertEqual(b["total"], 204)
        self.assertFalse(f.bbraft_connection_fits(b, 200, 3, 0))
        self.assertTrue(f.bbraft_connection_fits(b, 300, 3, 0))


if __name__ == "__main__":
    unittest.main()
