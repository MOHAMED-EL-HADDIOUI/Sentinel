"""Ingestion stress engine (Phase 6). Stdlib only; no broker required.

Measures generator + ``libs.loadshed`` classifier throughput locally.
With ``--kafka`` it additionally produces to ``telemetry.*.raw`` via
kafka-python-ng and folds broker ack latency into the measurements.

Prints EXACTLY one line of machine-readable JSON to stdout::

    {"target_rate": ..., "actual_rate": ..., "p50_latency_ms": ...,
     "p95_latency_ms": ..., "p99_latency_ms": ..., "dropped": ..., "errors": ...}

Everything else (progress, kafka warnings) goes to stderr.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import pathlib
import random
import sys
import time

MAX_EVENTS = 200_000
BATCH = 5_000

_KNOWN_MIX = ("logs", "metrics", "traces", "events", "flows", "k8s")


def _load_priorities():
    here = pathlib.Path(__file__).resolve()
    for base in (here.parents[2], here.parents[1], pathlib.Path.cwd()):
        cand = base / "libs" / "loadshed" / "priorities.py"
        if cand.exists():
            spec = importlib.util.spec_from_file_location("loadshed_priorities", cand)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    raise RuntimeError("libs/loadshed/priorities.py not found")


def parse_rate(raw: str) -> int:
    text = str(raw).strip().lower().replace("_", "").replace(" ", "")
    mult = 1
    if text.endswith("m"):
        mult = 1_000_000
        text = text[:-1]
    elif text.endswith("k"):
        mult = 1_000
        text = text[:-1]
    return int(float(text) * mult)


def parse_list(raw: str, allowed: tuple) -> list:
    if raw is None:
        return []
    items = [p.strip().lower() for p in str(raw).split(",") if p.strip()]
    if items == ["all"] or not items:
        return list(allowed) if not items else items
    bad = [i for i in items if i not in allowed]
    if bad:
        raise ValueError("unknown values: %s (allowed: %s)" % (bad, list(allowed)))
    return items


def percentile(sorted_vals: list, pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = rank - lo
    return float(sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Sentinel ingestion stress engine")
    ap.add_argument("--rate", default="1k",
                    help="target eps: 1k/10k/50k/100k/250k/500k/1M or plain int")
    ap.add_argument("--duration", type=float, default=2.0, help="seconds (budget)")
    ap.add_argument("--mix", default=",".join(_KNOWN_MIX),
                    help="comma subset of logs,metrics,traces,events,flows,k8s")
    ap.add_argument("--shape", default="steady",
                    choices=["burst", "steady", "random", "hot-partition"])
    ap.add_argument("--payload", default="small",
                    choices=["small", "large", "high-cardinality"])
    ap.add_argument("--faults", default="",
                    help="comma subset of out-of-order,duplicates,lossy")
    ap.add_argument("--kafka", action="store_true",
                    help="also produce via kafka-python-ng to telemetry.*.raw")
    ap.add_argument("--kafka-bootstrap", default="localhost:9092")
    ap.add_argument("--seed", type=int, default=42)
    return ap


_SEV_TABLE = (("info", 0.90), ("error", 0.04), ("critical", 0.005),
              ("debug", 0.05), ("warning", 0.005))


def _pick_severity(rng: random.Random) -> str:
    roll = rng.random()
    cumulative = 0.0
    for name, prob in _SEV_TABLE:
        cumulative += prob
        if roll < cumulative:
            return name
    return "info"


def make_event(rng: random.Random, kind: str, idx: int, shape: str,
               payload: str, n_tenants: int = 50, n_services: int = 20) -> dict:
    if shape == "hot-partition":
        tenant = "tenant-0000" if rng.random() < 0.9 else "tenant-%04d" % rng.randrange(n_tenants)
        service = "svc-00" if rng.random() < 0.9 else "svc-%02d" % rng.randrange(n_services)
    elif shape == "burst":
        tenant = "tenant-%04d" % rng.randrange(max(1, n_tenants // 10))
        service = "svc-%02d" % rng.randrange(max(1, n_services // 4))
    elif shape == "random":
        tenant = "tenant-%04d" % rng.randrange(n_tenants * 4)
        service = "svc-%02d" % rng.randrange(n_services * 4)
    else:  # steady round-robin-ish
        tenant = "tenant-%04d" % (idx % n_tenants)
        service = "svc-%02d" % ((idx // n_tenants) % n_services)
    ev = {"tenant_id": tenant, "service_id": service, "ts": time.time()}
    if kind == "logs":
        ev.update({"type": "log", "severity": _pick_severity(rng),
                   "message": "stress log line %d" % idx})
    elif kind == "metrics":
        ev.update({"type": "metric", "name": "cpu.util",
                   "value": rng.random() * 100.0})
    elif kind == "traces":
        ev.update({"type": "span", "severity": "info",
                   "trace_id": "trace-%08d" % rng.randrange(1 << 31)})
    elif kind == "events":
        ev.update({"type": "event", "severity": "critical" if idx % 500 == 0 else "info",
                   "name": "deploy.%d" % (idx % 7)})
    elif kind == "flows":
        ev.update({"type": "flow", "src": "10.0.%d.%d" % (rng.randrange(256), rng.randrange(256)),
                   "dst": "10.1.%d.%d" % (rng.randrange(256), rng.randrange(256))})
    elif kind == "k8s":
        ev.update({"type": "log", "source": "k8s", "severity": "info",
                   "pod": "pod-%d" % rng.randrange(200)})
    if payload == "large":
        ev["payload"] = "x" * 1024
    elif payload == "high-cardinality":
        ev["trace_id"] = "hc-%d-%08x" % (idx, rng.randrange(1 << 32))
        ev["service_id"] = "svc-hc-%d" % idx
    return ev


def apply_faults(events: list, faults: list, rng: random.Random) -> tuple:
    """Apply lossy/duplicates/out-of-order. Returns (events, fault_dropped)."""
    fault_dropped = 0
    if "lossy" in faults and events:
        keep = [e for e in events if rng.random() >= 0.01]
        fault_dropped = len(events) - len(keep)
        events = keep
    if "duplicates" in faults and events:
        extra = [dict(rng.choice(events)) for _ in range(max(1, len(events) // 100))]
        events = events + extra
    if "out-of-order" in faults and events:
        base = time.time()
        for e in events:
            if rng.random() < 0.05:
                e["ts"] = base - rng.random() * 30.0
    return events, fault_dropped


def run(args) -> dict:
    priorities = _load_priorities()
    target_rate = parse_rate(args.rate)
    mix = parse_list(args.mix, _KNOWN_MIX)
    if not mix:
        mix = list(_KNOWN_MIX)
    faults = parse_list(args.faults, ("out-of-order", "duplicates", "lossy")) \
        if args.faults and args.faults.strip() else []
    total = min(max(1, int(target_rate * max(args.duration, 0.001))), MAX_EVENTS)
    rng = random.Random(args.seed)
    shedder = priorities.LoadShedder(capacity_per_sec=max(1, target_rate))

    producer = None
    if args.kafka:
        try:
            from kafka import KafkaProducer  # kafka-python-ng provides `kafka`
            producer = KafkaProducer(
                bootstrap_servers=args.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=5, retries=0, request_timeout_ms=3000,
            )
        except Exception as exc:  # noqa: BLE001 - must stay up without a broker
            print("stress: kafka unavailable (%s); continuing locally" % exc,
                  file=sys.stderr)
            producer = None

    latencies: list = []
    dropped = 0
    errors = 0
    processed = 0
    start = time.perf_counter()
    kinds = [mix[i % len(mix)] for i in range(total)]
    for lo in range(0, total, BATCH):
        batch = kinds[lo:lo + BATCH]
        events = [make_event(rng, k, lo + i, args.shape, args.payload)
                  for i, k in enumerate(batch)]
        events, fault_dropped = apply_faults(events, faults, rng)
        dropped += fault_dropped
        for ev in events:
            t0 = time.perf_counter()
            try:
                action, _reason = shedder.decide(ev)
                if action == "drop":
                    dropped += 1
                if producer is not None:
                    try:
                        topic = "telemetry.%s.raw" % str(ev.get("type", "log"))
                        fut = producer.send(topic, value=ev)
                        fut.get(timeout=5)
                    except Exception:  # noqa: BLE001 - per-event broker failure
                        errors += 1
            except Exception:  # noqa: BLE001 - never crash the harness
                errors += 1
            latencies.append((time.perf_counter() - t0) * 1000.0)
            processed += 1
    elapsed = max(time.perf_counter() - start, 1e-9)
    if producer is not None:
        try:
            producer.flush(timeout=5)
            producer.close()
        except Exception:  # noqa: BLE001
            pass
    latencies.sort()
    return {
        "target_rate": target_rate,
        "actual_rate": processed / elapsed,
        "p50_latency_ms": percentile(latencies, 50),
        "p95_latency_ms": percentile(latencies, 95),
        "p99_latency_ms": percentile(latencies, 99),
        "dropped": dropped,
        "errors": errors,
    }


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    result = run(args)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
