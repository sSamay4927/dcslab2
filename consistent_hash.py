"""Consistent hashing ring with virtual nodes.

Each physical cache server is placed on a 32-bit hash ring many times
("virtual nodes") so that keys spread evenly. A key belongs to the first
virtual node found clockwise from the key's own hash. When a server is
added or removed, only the keys in its arcs of the ring move, about 1/N
of all keys, instead of nearly all keys as with `hash(key) % N`.
"""
import bisect
import hashlib


class ConsistentHashRing:
    def __init__(self, nodes=(), vnodes=100):
        self.vnodes = vnodes
        self._ring = {}        # ring position -> node name
        self._positions = []   # sorted ring positions
        for node in nodes:
            self.add_node(node)

    @staticmethod
    def _hash(value):
        """32-bit position on the ring (first 8 hex digits of MD5)."""
        return int(hashlib.md5(value.encode("utf-8")).hexdigest()[:8], 16)

    def add_node(self, node):
        for i in range(self.vnodes):
            pos = self._hash(f"{node}#{i}")
            if pos not in self._ring:
                self._ring[pos] = node
                bisect.insort(self._positions, pos)

    def remove_node(self, node):
        for i in range(self.vnodes):
            pos = self._hash(f"{node}#{i}")
            if self._ring.get(pos) == node:
                del self._ring[pos]
                self._positions.pop(bisect.bisect_left(self._positions, pos))

    def get_node(self, key):
        if not self._positions:
            raise RuntimeError("the hash ring has no nodes")
        idx = bisect.bisect(self._positions, self._hash(key)) % len(self._positions)
        return self._ring[self._positions[idx]]

    @property
    def nodes(self):
        return sorted(set(self._ring.values()))

    def __contains__(self, node):
        return node in self._ring.values()
