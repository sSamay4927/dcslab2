"""Client for a cluster of independent Memcached servers.

Memcached servers never talk to each other; the client decides which
server owns each key. This class does that with a consistent hash ring,
and handles failures: a server that stops answering is taken out of the
ring (its keys are re-routed to the remaining servers) and is retried
after `retry_after` seconds.
"""
import logging
import threading
import time
from collections import Counter

from pymemcache.client.base import PooledClient
from pymemcache.exceptions import MemcacheError

from consistent_hash import ConsistentHashRing

log = logging.getLogger("distributed_cache")
NETWORK_ERRORS = (MemcacheError, OSError)


class DistributedCache:
    def __init__(self, servers, vnodes=100, timeout=0.5, retry_after=30):
        self.servers = list(servers)
        self.retry_after = retry_after
        self.ring = ConsistentHashRing(self.servers, vnodes)
        # PooledClient is thread-safe: each thread borrows its own connection.
        # no_delay=True sets TCP_NODELAY, avoiding ~40 ms Nagle delays per request.
        self.clients = {
            s: PooledClient(self._address(s), connect_timeout=timeout, timeout=timeout,
                            no_delay=True, max_pool_size=64)
            for s in self.servers
        }
        self.down_since = {}           # server -> time it was marked down
        self.counters = Counter()      # client-side hits / misses / errors
        self._lock = threading.Lock()

    @staticmethod
    def _address(server):
        host, port = server.rsplit(":", 1)
        return host, int(port)

    # ---- routing and failure handling -------------------------------------
    def node_for(self, key):
        self._revive_servers()
        with self._lock:
            return self.ring.get_node(key)

    def _mark_down(self, server, error):
        with self._lock:
            if server in self.ring:
                self.ring.remove_node(server)
                self.down_since[server] = time.monotonic()
                log.warning("server %s marked DOWN (%s); its keys are re-routed", server, error)

    def _revive_servers(self):
        now = time.monotonic()
        for server, since in list(self.down_since.items()):
            if now - since < self.retry_after:
                continue
            try:
                self.clients[server].version()
            except NETWORK_ERRORS:
                self.down_since[server] = now          # still down; try again later
                continue
            with self._lock:
                self.ring.add_node(server)
                self.down_since.pop(server, None)
            log.warning("server %s is back UP and rejoined the ring", server)

    def _call(self, key, operation, default):
        """Run operation(client) on the server owning key; on failure, re-route once."""
        for _ in range(2):
            try:
                server = self.node_for(key)
            except RuntimeError:                       # every server is down
                self.counters["errors"] += 1
                return default
            try:
                return operation(self.clients[server])
            except NETWORK_ERRORS as error:
                self.counters["errors"] += 1
                self._mark_down(server, error)
        return default

    # ---- cache operations -------------------------------------------------
    def get(self, key):
        value = self._call(key, lambda c: c.get(key), None)
        self.counters["hits" if value is not None else "misses"] += 1
        return value

    def set(self, key, value, expire=0):
        return bool(self._call(key, lambda c: c.set(key, value, expire=expire, noreply=False), False))

    def add(self, key, value, expire=0):
        """Store only if absent (used as a lock).

        True: this caller stored it. False: the key already existed.
        None: no cache server could be reached.
        """
        return self._call(key, lambda c: c.add(key, value, expire=expire, noreply=False), None)

    def delete(self, key):
        return bool(self._call(key, lambda c: c.delete(key, noreply=False), False))

    def flush_all(self):
        for server in self.ring.nodes:
            try:
                self.clients[server].flush_all(noreply=False)
            except NETWORK_ERRORS as error:
                self._mark_down(server, error)

    def server_stats(self):
        """Per-server counters from the STATS command (None if unreachable)."""
        wanted = ("curr_items", "get_hits", "get_misses", "evictions", "bytes",
                  "limit_maxbytes", "curr_connections", "uptime")
        result = {}
        for server in self.servers:
            try:
                raw = self.clients[server].stats()
                result[server] = {k: raw.get(k.encode()) for k in wanted}
            except NETWORK_ERRORS:
                result[server] = None
        return result

    def close(self):
        for client in self.clients.values():
            client.close()
