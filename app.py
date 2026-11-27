"""REST API for the product catalogue, cached by a Memcached cluster.

Run:  python3 app.py           (serves on http://127.0.0.1:5000)

GET  /products/<id>          product, with "source": cache | database
PUT  /products/<id>/price    {"price": 3999}  -> updates DB, invalidates cache
GET  /cluster                which servers are up, per-server STATS
GET  /cluster/route/<key>    which server owns a key
"""
import logging
import os
import time

from flask import Flask, jsonify, request

from database import ProductDatabase
from distributed_cache import DistributedCache
from product_service import ProductService

SERVERS = os.environ.get(
    "MEMCACHED_SERVERS", "127.0.0.1:11211,127.0.0.1:11212,127.0.0.1:11213").split(",")
TTL = int(os.environ.get("CACHE_TTL", "300"))
DB_LATENCY = float(os.environ.get("DB_LATENCY_MS", "50")) / 1000

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

cache = DistributedCache(SERVERS, retry_after=10)
db = ProductDatabase("products.db", latency=DB_LATENCY)
db.init()
service = ProductService(cache, db, ttl=TTL)
app = Flask(__name__)


@app.get("/products/<int:product_id>")
def get_product(product_id):
    start = time.perf_counter()
    product, source = service.get_product(product_id)
    elapsed = round((time.perf_counter() - start) * 1000, 2)
    if product is None:
        return jsonify(error="product not found"), 404
    return jsonify(product=product, source=source, elapsed_ms=elapsed,
                   cache_node=cache.node_for(service.key(product_id)))


@app.put("/products/<int:product_id>/price")
def update_price(product_id):
    body = request.get_json(silent=True) or {}
    price = body.get("price")
    if not isinstance(price, int) or price <= 0:
        return jsonify(error="price must be a positive integer"), 400
    if not service.update_price(product_id, price):
        return jsonify(error="product not found"), 404
    return jsonify(updated=True, product_id=product_id, price=price, cache="invalidated")


@app.get("/cluster")
def cluster():
    return jsonify(servers_up=cache.ring.nodes,
                   servers_down=sorted(cache.down_since),
                   client_counters=dict(cache.counters),
                   database_queries=db.queries,
                   server_stats=cache.server_stats())


@app.get("/cluster/route/<path:key>")
def route(key):
    return jsonify(key=key, server=cache.node_for(key))


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", "5000")), threaded=True)
