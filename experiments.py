"""Experiments for the report: run with the 3-node cluster started.

    python3 experiments.py            # all experiments
    python3 experiments.py 4          # only experiment 4

1. Key distribution across nodes (consistent hashing, 100 virtual nodes)
2. Keys moved when a 4th node is added: consistent vs modulo hashing
3. Latency: cache hit vs cache miss
4. Throughput: 1,000 skewed requests with and without the cache
5. Cache stampede: 50 simultaneous requests for one missing key
6. Node failure: stop one node and watch requests re-route
"""
import json
import random
import statistics
import subprocess
import sys
import threading
import time
import zlib
from collections import Counter

from consistent_hash import ConsistentHashRing
from database import ProductDatabase
from distributed_cache import DistributedCache
from product_service import ProductService

SERVERS = ["127.0.0.1:11211", "127.0.0.1:11212", "127.0.0.1:11213"]
PRODUCTS = 200


def header(title):
    print(f"\n{'=' * 64}\n{title}\n{'=' * 64}")


def setup(stampede_protection=True):
    cache = DistributedCache(SERVERS, retry_after=2)
    db = ProductDatabase("products.db", latency=0.050)
    db.init(PRODUCTS)
    return cache, db, ProductService(cache, db, ttl=300, stampede_protection=stampede_protection)


def exp1_distribution():
    header("1. Key distribution across 3 nodes (10,000 keys)")
    ring = ConsistentHashRing(SERVERS, vnodes=100)
    counts = Counter(ring.get_node(f"product:{i}") for i in range(10_000))
    for server in SERVERS:
        print(f"  {server}  {counts[server]:5d} keys  ({counts[server] / 100:.1f} %)")


def exp2_rebalancing():
    header("2. Adding a 4th node: how many of 10,000 keys move?")
    keys = [f"product:{i}" for i in range(10_000)]
    ring = ConsistentHashRing(SERVERS, vnodes=100)
    before = {k: ring.get_node(k) for k in keys}
    ring.add_node("127.0.0.1:11214")
    moved_ring = sum(before[k] != ring.get_node(k) for k in keys)

    def modulo(key, n):
        return zlib.crc32(key.encode()) % n
    moved_mod = sum(modulo(k, 3) != modulo(k, 4) for k in keys)
    print(f"  Consistent hashing : {moved_ring:5d} keys moved ({moved_ring / 100:.1f} %)   ideal = 25 %")
    print(f"  Modulo hashing     : {moved_mod:5d} keys moved ({moved_mod / 100:.1f} %)")


def exp3_latency():
    header("3. Latency of a single read (50 samples each)")
    cache, db, service = setup()
    cache.flush_all()
    miss, hit = [], []
    for pid in range(1, 51):
        t = time.perf_counter(); service.get_product(pid); miss.append((time.perf_counter() - t) * 1000)
        t = time.perf_counter(); service.get_product(pid); hit.append((time.perf_counter() - t) * 1000)
    print(f"  Cache miss (database): median {statistics.median(miss):6.2f} ms")
    print(f"  Cache hit  (memcached): median {statistics.median(hit):6.2f} ms")
    print(f"  A hit is {statistics.median(miss) / statistics.median(hit):.0f}x faster")


def exp4_throughput(requests=1000):
    header(f"4. {requests:,} requests, {PRODUCTS} products, skewed popularity")
    cache, db, service = setup()
    random.seed(42)
    ids = random.choices(range(1, PRODUCTS + 1),
                         weights=[1 / i for i in range(1, PRODUCTS + 1)], k=requests)
    t = time.perf_counter()
    for pid in ids:
        db.get_product(pid)
    without = time.perf_counter() - t

    cache.flush_all()
    db.queries = 0
    before = cache.server_stats()          # server counters are cumulative
    t = time.perf_counter()
    sources = Counter(service.get_product(pid)[1] for pid in ids)
    with_cache = time.perf_counter() - t
    after = cache.server_stats()
    print(f"  Without cache : {without:6.2f} s   ({requests} database queries)")
    print(f"  With cache    : {with_cache:6.2f} s   ({db.queries} database queries, "
          f"{sources['cache']} cache hits)")
    print(f"  Hit ratio {sources['cache'] / requests:.1%}   speed-up {without / with_cache:.1f}x")
    print("  Per node during this run (from each server's STATS):")
    for server in SERVERS:
        a, b = after[server], before[server]
        print(f"    {server}: items={a['curr_items']:3d}  "
              f"hits={a['get_hits'] - b['get_hits']:4d}  "
              f"misses={a['get_misses'] - b['get_misses']:3d}  evictions={a['evictions']}")


def exp5_stampede(threads=50):
    header(f"5. Cache stampede: {threads} simultaneous requests for one missing key")
    for protected in (False, True):
        cache, db, service = setup(stampede_protection=protected)
        cache.flush_all()
        db.queries = 0
        barrier = threading.Barrier(threads)

        def worker():
            barrier.wait()
            service.get_product(7)
        workers = [threading.Thread(target=worker) for _ in range(threads)]
        for w in workers:
            w.start()
        for w in workers:
            w.join()
        label = "with ADD-based lock" if protected else "no protection      "
        print(f"  {label}: {db.queries:2d} database queries")


def exp6_failover():
    header("6. Node failure: stop 127.0.0.1:11212 while serving requests")
    cache, db, service = setup()
    cache.flush_all()
    ids = range(1, PRODUCTS + 1)
    owner = Counter(cache.node_for(service.key(i)) for i in ids)
    print("  Keys per node before failure: " +
          ", ".join(f"{s[-5:]}={owner[s]}" for s in SERVERS))

    def read_all(label):
        db.queries = 0
        t = time.perf_counter()
        sources = Counter(service.get_product(i)[1] for i in ids)
        print(f"  {label:<26} hits={sources['cache']:3d}  misses={sources['database']:3d}  "
              f"db_queries={db.queries:3d}  time={time.perf_counter() - t:5.2f} s")

    read_all("Pass 1 (cold cache)")
    read_all("Pass 2 (warm cache)")
    subprocess.run(["./cluster.sh", "stop-node", "11212"], check=True)
    read_all("Pass 3 (node 11212 down)")
    read_all("Pass 4 (re-cached)")
    print(f"  Ring now: {cache.ring.nodes}")
    subprocess.run(["./cluster.sh", "start-node", "11212"], check=True)
    time.sleep(2.5)                                    # retry_after = 2 s
    read_all("Pass 5 (node 11212 back)")
    print(f"  Ring now: {cache.ring.nodes}")


EXPERIMENTS = {1: exp1_distribution, 2: exp2_rebalancing, 3: exp3_latency,
               4: exp4_throughput, 5: exp5_stampede, 6: exp6_failover}

if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.WARNING, format="  [%(levelname)s] %(message)s")
    chosen = [int(a) for a in sys.argv[1:]] or list(EXPERIMENTS)
    for number in chosen:
        EXPERIMENTS[number]()
