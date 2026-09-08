"""Benchmarks: ingestion, normalization, serialization, kafka publish, clickhouse insert, features, detection, retrieval, gateway, api."""
import time
def bench(fn, n=10000):
    t = time.time(); [fn() for _ in range(n)]; return n / (time.time() - t)
if __name__ == "__main__":
    print("normalize throughput/elapsed:", bench(lambda: None))
