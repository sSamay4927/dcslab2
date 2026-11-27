"""Product database (SQLite) standing in for a remote relational database.

SQLite runs inside the process and answers in microseconds, so every
query sleeps for `latency` seconds (50 ms by default) to imitate the
network round-trip and query time of a database on another server.
"""
import sqlite3
import threading
import time


class ProductDatabase:
    def __init__(self, path="products.db", latency=0.050):
        self.path = path
        self.latency = latency
        self.queries = 0
        self._lock = threading.Lock()

    def _connect(self):
        return sqlite3.connect(self.path, timeout=10)

    def init(self, count=200):
        with self._connect() as db:
            db.execute("CREATE TABLE IF NOT EXISTS products ("
                       "id INTEGER PRIMARY KEY, name TEXT, category TEXT, "
                       "price INTEGER, stock INTEGER)")
            categories = ("Laptops", "Phones", "Audio", "Cameras", "Accessories")
            db.executemany(
                "INSERT OR IGNORE INTO products VALUES (?, ?, ?, ?, ?)",
                [(i, f"Product {i}", categories[i % 5], 500 + 37 * i, 10 + i % 25)
                 for i in range(1, count + 1)])

    def _count_query(self):
        with self._lock:
            self.queries += 1
        time.sleep(self.latency)

    def get_product(self, product_id):
        self._count_query()
        with self._connect() as db:
            row = db.execute("SELECT id, name, category, price, stock FROM products "
                             "WHERE id = ?", (product_id,)).fetchone()
        if row is None:
            return None
        return dict(zip(("id", "name", "category", "price", "stock"), row))

    def update_price(self, product_id, price):
        self._count_query()
        with self._connect() as db:
            changed = db.execute("UPDATE products SET price = ? WHERE id = ?",
                                 (price, product_id)).rowcount
        return changed == 1
