# Distributed Caching with Memcached: Implementation

Distributed Computing Systems, Lab Assignment 2, IIIT Nagpur

A product-catalogue web service whose database reads are cached by a **3-node Memcached cluster**. The client spreads keys across independent Memcached servers using a **consistent hash ring written from scratch**, detects node failures, re-routes keys to surviving nodes, and protects against cache stampedes.

---

## Architecture

```text
             HTTP                     cache-aside
 curl / browser ──▶ Flask REST API ──▶ ProductService ──┬──▶ DistributedCache ──▶ memcached :11211
                    (app.py)          (product_service)  │    (consistent hash     memcached :11212
                                                         │     ring, failover)     memcached :11213
                                                         └──▶ ProductDatabase (SQLite, +50 ms per query)
```

### Concepts Demonstrated

| Concept | Implementation |
|---|---|
| Consistent hashing with virtual nodes | `ConsistentHashRing` in `consistent_hash.py` (32-bit MD5, 100 virtual nodes per server) |
| Client-side key distribution | `DistributedCache` in `distributed_cache.py` (`PooledClient` with `no_delay=True`, `max_pool_size=64`) |
| Failure detection, re-routing & rejoin | `DistributedCache._mark_down` and `DistributedCache._revive_servers` |
| Cache-aside reads with TTL | `ProductService.get_product` in `product_service.py` |
| Cache invalidation on write | `ProductService.update_price` in `product_service.py` |
| Cache-stampede protection | Memcached `ADD` lock (`lock:product:<id>`, 5 s TTL) in `ProductService.get_product` |
| Graceful degradation | Falls back to SQLite when all cache nodes are unreachable (verified in `test_project.py`) |
| Cluster monitoring | `DistributedCache.server_stats()` via Memcached `STATS` and `GET /cluster` in `app.py` |

---

## Project Files

| File | Purpose |
|---|---|
| `cluster.sh` | Bash script to start/stop/check the 3 local Memcached nodes (`11211`, `11212`, `11213`) or individual nodes |
| `consistent_hash.py` | `ConsistentHashRing` implementation using MD5 and `bisect` |
| `distributed_cache.py` | `DistributedCache` client (`get`, `set`, `add`, `delete`, `flush_all`, `server_stats`, failover) |
| `database.py` | `ProductDatabase` (SQLite `products.db` with 200 seeded products and simulated 50 ms latency) |
| `product_service.py` | `ProductService` business logic (cache-aside, invalidation, stampede lock) |
| `app.py` | Flask REST API server |
| `experiments.py` | Six reproducible experiments covering distribution, rebalancing, latency, throughput, stampede, and failover |
| `test_project.py` | 9 unit and integration tests (`unittest`) |
| `requirements.txt` | Python dependencies (`pymemcache==4.0.0`, `flask>=3.0`) |
| `api_output.txt` | Sample `curl` responses from the Flask API |
| `experiments_output.txt` | Recorded output from running `experiments.py` |

---

## Prerequisites & Setup

This project targets **Linux / Ubuntu (22.04 or 24.04)** natively, because `cluster.sh` (and Experiment 6 in `experiments.py`) manages local `memcached` daemons using `memcached`, `nc` (netcat), and `kill`.

### Option A: Ubuntu 22.04 / 24.04 (Recommended)

1. **Install system packages (`memcached`, `netcat-openbsd`, Python 3 & pip):**
   ```bash
   sudo apt update
   sudo apt install -y memcached netcat-openbsd python3 python3-pip python3-venv
   ```

2. **Free port `11211`:**
   Ubuntu starts a system-wide `memcached` service on port `11211` automatically after installation. Stop and disable it so `cluster.sh` can bind `11211`, `11212`, and `11213`:
   ```bash
   sudo systemctl stop memcached
   sudo systemctl disable memcached   # optional: prevents auto-start on reboot
   ```

3. **Create a virtual environment and install Python dependencies:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
   *(If you prefer installing globally on Ubuntu 24.04+ where PEP 668 blocks system `pip`, use a venv as shown above or `pip install --break-system-packages -r requirements.txt`.)*

4. **Make `cluster.sh` executable (and strip Windows CRLF line endings if copied from Windows):**
   ```bash
   sed -i 's/\r$//' cluster.sh
   chmod +x cluster.sh
   ```

5. **Start the 3-node Memcached cluster:**
   ```bash
   ./cluster.sh start
   ./cluster.sh status
   ```
   Expected `status` output shows `node 11211  UP`, `node 11212  UP`, and `node 11213  UP` along with each node's Memcached version. PID files are stored in `./run/memcached-<port>.pid`.

---

### Option B: Windows (via WSL2 Ubuntu — Recommended on Windows)

Windows does not ship with a native `memcached` daemon or bash environment for `cluster.sh`. Use **WSL2 with Ubuntu**:

1. Open PowerShell and install/launch Ubuntu in WSL (if not already set up):
   ```powershell
   wsl --install -d Ubuntu
   ```
2. Inside the WSL Ubuntu terminal, navigate to the project directory (e.g. `/mnt/c/Users/<user>/Downloads/memcached-project/memcached-project`) and follow **Option A** above.
   * Make sure to run `sed -i 's/\r$//' cluster.sh` if the repository was downloaded on Windows, otherwise bash will fail with `\r: command not found`.

### Option C: macOS or Docker (Alternative)

* **macOS (Homebrew):**
  ```bash
  brew install memcached netcat python3
  python3 -m venv .venv && source .venv/bin/activate
  pip install -r requirements.txt
  sed -i '' 's/\r$//' cluster.sh && chmod +x cluster.sh
  ./cluster.sh start
  ```
* **Docker (any OS, for API & Tests 1–5; Experiment 6 requires `cluster.sh`):**
  ```bash
  docker run -d --name mc1 -p 127.0.0.1:11211:11211 memcached:1.6
  docker run -d --name mc2 -p 127.0.0.1:11212:11211 memcached:1.6
  docker run -d --name mc3 -p 127.0.0.1:11213:11211 memcached:1.6
  ```
  Then install `requirements.txt` in Python and run `test_project.py`, `app.py`, or `experiments.py 1 2 3 4 5`.

---

## Running the Project

### 1. Cluster Management (`cluster.sh`)

```bash
./cluster.sh start             # start nodes on 11211, 11212, 11213 (64 MB RAM each)
./cluster.sh status            # check UP/DOWN status and version of all 3 nodes
./cluster.sh stop-node 11212   # simulate a single-node failure
./cluster.sh start-node 11212  # bring the node back up
./cluster.sh stop              # stop all 3 nodes
```

You can override memory per node with `MEMORY_MB=128 ./cluster.sh start`.

### 2. Unit & Integration Tests

```bash
python3 -m unittest -v test_project.py
```

* `TestConsistentHashRing` (5 tests) and `TestCacheUnavailable` (1 test) run **without** Memcached.
* `TestCacheAside` (3 tests) requires the Memcached cluster to be running; otherwise those 3 tests are automatically skipped.

### 3. Experiments

```bash
python3 experiments.py         # run all 6 experiments (~80 s total)
python3 experiments.py 5       # run only experiment 5 (cache stampede)
python3 experiments.py 1 2 3   # run a subset of experiments
```

* Experiments `1`–`2` only test `ConsistentHashRing` in memory.
* Experiments `3`–`5` require the 3-node Memcached cluster.
* Experiment `6` (`exp6_failover`) runs `./cluster.sh stop-node 11212` and `./cluster.sh start-node 11212` automatically.

### 4. REST API (`app.py`)

Start the Flask server:

```bash
python3 app.py
```

By default it listens on `http://127.0.0.1:5000` (`threaded=True`).

Test endpoints in a second terminal:

```bash
# 1st call: cache miss -> reads SQLite (~50 ms), populates cache
curl http://127.0.0.1:5000/products/42

# 2nd call: cache hit -> reads Memcached (<1 ms)
curl http://127.0.0.1:5000/products/42

# Update price in DB and invalidate cache key
curl -X PUT -H 'Content-Type: application/json' \
     -d '{"price": 2099}' http://127.0.0.1:5000/products/42/price

# View cluster health, client counters, DB query count, and Memcached STATS
curl http://127.0.0.1:5000/cluster

# Check which node owns a specific cache key
curl http://127.0.0.1:5000/cluster/route/product:42
```

---

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `MEMCACHED_SERVERS` | `127.0.0.1:11211,127.0.0.1:11212,127.0.0.1:11213` | Comma-separated list of `host:port` Memcached nodes |
| `CACHE_TTL` | `300` | Cache entry TTL in seconds |
| `DB_LATENCY_MS` | `50` | Simulated SQLite query latency in milliseconds |
| `PORT` | `5000` | Flask HTTP server port |
| `MEMORY_MB` | `64` | Memory limit (MB) per Memcached instance in `cluster.sh` |

---

## Troubleshooting

* **Port `11211` already in use / `node 11211 already running` before starting cluster:**
  Stop the default OS service (`sudo systemctl stop memcached`) and re-run `./cluster.sh start`.
* **`./cluster.sh: line 2: $'\r': command not found`:**
  The script has Windows CRLF line endings. Run `sed -i 's/\r$//' cluster.sh`.
* **`nc: invalid option -- 'q'` (on macOS or non-OpenBSD netcat):**
  `cluster.sh` uses `nc -q1` from `netcat-openbsd` on Ubuntu. Install `netcat-openbsd` on Debian/Ubuntu, or adjust `-q1` if using a different `nc` implementation.
* **Tests skipped (`start the cluster first: ./cluster.sh start`):**
  `TestCacheAside` checks `127.0.0.1:11211` and skips if nothing is listening. Start the cluster first.

---

## Results (Ubuntu 24.04, memcached 1.6.24, Python 3.13)

Full recorded outputs are in `experiments_output.txt` and `api_output.txt`.

| Experiment | Result |
|---|---|
| 1. Distribution of 10,000 keys | 34.3 % / 31.2 % / 34.5 % across the 3 nodes |
| 2. Keys moved when a 4th node is added | Consistent hashing **27.8 %** (ideal 25 %) vs modulo hashing **75.2 %** |
| 3. Single read latency (median) | Miss 51.37 ms, Hit **0.14 ms** (366× faster) |
| 4. 1,000 skewed requests | 50.45 s → **8.74 s** (5.8× faster), 83.0 % hit ratio, 170 DB queries instead of 1,000 |
| 5. 50 simultaneous requests for one missing key | **50** DB queries without protection, **1** with the `ADD` lock |
| 6. Node 11212 stopped | Only its **61** keys missed and were re-cached on surviving nodes; the other 139 stayed hits; node rejoined automatically |

### Implementation Notes

* The 50 ms delay in `database.py` imitates a remote database round-trip; SQLite itself answers in microseconds.
* `no_delay=True` (`TCP_NODELAY`) is enabled on `PooledClient` to avoid ~40 ms Nagle / delayed-ACK pauses on small Memcached requests.
* `PooledClient` is used because pymemcache's plain `Client` shares a single socket and is not thread-safe across Flask worker threads or Experiment 5's 50 concurrent threads.
* Memcached nodes bind only to `127.0.0.1` with UDP disabled (`-l 127.0.0.1 -U 0` in `cluster.sh`) since Memcached has no authentication by default.
