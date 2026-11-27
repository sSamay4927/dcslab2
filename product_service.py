"""Cache-aside product service with invalidation and stampede protection.

read : look in Memcached first; on a miss, read the database and store
       the result with a TTL.
write: update the database, then DELETE the cached copy (invalidation).
stampede protection: when a popular key is missing, only the request that
       wins an ADD on a short-lived lock key queries the database; the
       others wait briefly and read the value it stored.
"""
import json
import time


class ProductService:
    def __init__(self, cache, db, ttl=300, lock_ttl=5, stampede_protection=True):
        self.cache = cache
        self.db = db
        self.ttl = ttl
        self.lock_ttl = lock_ttl
        self.stampede_protection = stampede_protection

    @staticmethod
    def key(product_id):
        return f"product:{product_id}"

    def get_product(self, product_id):
        """Return (product or None, source) where source is 'cache' or 'database'."""
        key = self.key(product_id)
        cached = self.cache.get(key)
        if cached is not None:
            return json.loads(cached), "cache"

        if self.stampede_protection:
            lock_key = f"lock:{key}"
            acquired = self.cache.add(lock_key, "1", expire=self.lock_ttl)
            if acquired is None:
                # Cache unreachable: serve from the database rather than wait.
                return self.db.get_product(product_id), "database"
            if acquired is False:
                # Another request is already loading this key: wait for it.
                for _ in range(40):                     # up to ~2 s
                    time.sleep(0.05)
                    cached = self.cache.get(key)
                    if cached is not None:
                        return json.loads(cached), "cache"
            try:
                return self._load(product_id, key), "database"
            finally:
                self.cache.delete(lock_key)
        return self._load(product_id, key), "database"

    def _load(self, product_id, key):
        product = self.db.get_product(product_id)
        if product is not None:
            self.cache.set(key, json.dumps(product), expire=self.ttl)
        return product

    def update_price(self, product_id, price):
        updated = self.db.update_price(product_id, price)
        if updated:
            self.cache.delete(self.key(product_id))     # invalidate stale copy
        return updated
