"""Unit tests. The ring tests need no server; the others need ./cluster.sh start.

    python3 -m unittest -v test_project.py
"""
import json
import socket
import unittest
from collections import Counter

from consistent_hash import ConsistentHashRing

SERVERS = ["127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213"]


def cluster_running():
    try:
        socket.create_connection(("127.0.0.1", 11211), timeout=0.3).close()
        return True
    except OSError:
        return False


class TestConsistentHashRing(unittest.TestCase):
    def setUp(self):
        self.ring = ConsistentHashRing(SERVERS, vnodes=100)
        self.keys = [f"key:{i}" for i in range(5000)]

    def test_same_key_same_node(self):
        self.assertEqual(self.ring.get_node("product:42"), self.ring.get_node("product:42"))

    def test_keys_spread_over_all_nodes(self):
        counts = Counter(self.ring.get_node(k) for k in self.keys)
        for server in SERVERS:
            self.assertGreater(counts[server], 5000 * 0.20)   # each node holds > 20 %

    def test_adding_node_moves_about_one_quarter(self):
        before = {k: self.ring.get_node(k) for k in self.keys}
        self.ring.add_node("127.0.0.1:11214")
        moved = [k for k in self.keys if before[k] != self.ring.get_node(k)]
        self.assertLess(len(moved) / len(self.keys), 0.35)
        # every moved key must have moved to the NEW node
        self.assertTrue(all(self.ring.get_node(k) == "127.0.0.1:11214" for k in moved))

    def test_removing_node_only_moves_its_keys(self):
        before = {k: self.ring.get_node(k) for k in self.keys}
        self.ring.remove_node("127.0.0.1:11212")
        for k in self.keys:
            if before[k] != "127.0.0.1:11212":
                self.assertEqual(before[k], self.ring.get_node(k))

    def test_empty_ring_raises(self):
        with self.assertRaises(RuntimeError):
            ConsistentHashRing().get_node("x")


class TestCacheUnavailable(unittest.TestCase):
    """With every cache server down, requests must still be served from the DB."""

    def test_falls_back_to_database_quickly(self):
        import time
        from database import ProductDatabase
        from distributed_cache import DistributedCache
        from product_service import ProductService
        cache = DistributedCache(["127.0.0.1:1", "127.0.0.1:2"], timeout=0.2)  # nothing listens
        db = ProductDatabase("products.db", latency=0)
        db.init()
        service = ProductService(cache, db)
        start = time.perf_counter()
        product, source = service.get_product(3)
        self.assertEqual((product["id"], source), (3, "database"))
        self.assertLess(time.perf_counter() - start, 1.0)
        self.assertEqual(cache.ring.nodes, [])           # both servers marked down
        cache.close()


@unittest.skipUnless(cluster_running(), "start the cluster first: ./cluster.sh start")
class TestCacheAside(unittest.TestCase):
    def setUp(self):
        from database import ProductDatabase
        from distributed_cache import DistributedCache
        from product_service import ProductService
        self.cache = DistributedCache(SERVERS)
        self.cache.flush_all()
        self.db = ProductDatabase("products.db", latency=0)
        self.db.init()
        self.service = ProductService(self.cache, self.db)

    def tearDown(self):
        self.cache.close()

    def test_miss_then_hit(self):
        _, first = self.service.get_product(5)
        _, second = self.service.get_product(5)
        self.assertEqual((first, second), ("database", "cache"))

    def test_update_invalidates_cache(self):
        self.service.get_product(9)
        self.service.update_price(9, 1234)
        self.assertIsNone(self.cache.get("product:9"))
        product, source = self.service.get_product(9)
        self.assertEqual((product["price"], source), (1234, "database"))

    def test_value_stored_on_owning_node(self):
        self.service.get_product(11)
        owner = self.cache.node_for("product:11")
        raw = self.cache.clients[owner].get("product:11")
        self.assertEqual(json.loads(raw)["id"], 11)


if __name__ == "__main__":
    unittest.main(verbosity=2)
