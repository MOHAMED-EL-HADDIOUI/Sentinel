"""Unit tests for libs/loadshed (Phases 6+8). Stdlib only."""
import importlib.util
import pathlib


def load(name):
    p = pathlib.Path(__file__).resolve().parents[2] / "libs" / "loadshed" / name
    spec = importlib.util.spec_from_file_location("loadshed_%s" % name.replace(".", "_"), p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


pri = load("priorities.py")
LoadShedder, classify, route = pri.LoadShedder, pri.classify, pri.route
hot_partition_report = pri.hot_partition_report
P0, P1, P2, P3, P4 = pri.P0, pri.P1, pri.P2, pri.P3, pri.P4

NOW = 1_000_000.0


def test_classify_matrix():
    assert classify({"severity": "critical"}) == P0
    assert classify({"severity": "EMERGENCY"}) == P0
    assert classify({"incident": True, "severity": "info"}) == P0
    assert classify({"is_incident": 1}) == P0
    assert classify({"severity": "error"}) == P1
    assert classify({"status": 500}) == P1
    assert classify({"status_code": 503, "severity": "info"}) == P1
    assert classify({"type": "trace"}) == P2
    assert classify({"type": "span", "severity": "info"}) == P2
    assert classify({"type": "log"}) == P3
    assert classify({"type": "metric"}) == P3
    assert classify({}) == P3
    assert classify({"severity": "debug"}) == P4
    assert classify({"debug": True, "type": "log"}) == P4
    # priority beats debug: critical+debug stays P0, error+debug stays P1
    assert classify({"severity": "critical", "debug": True}) == P0
    assert classify({"severity": "error", "debug": True}) == P1
    # debug demotes trace-grade traffic to P4
    assert classify({"type": "span", "debug": True}) == P4


def test_p0_p1_never_dropped_under_10x_overload():
    for ev in ({"severity": "critical"}, {"severity": "error"},
               {"status_code": 500}, {"incident": True}):
        s = LoadShedder(capacity_per_sec=100, seed=7)
        for _ in range(1000):  # 10x overload in a single window
            action, _ = s.decide(dict(ev), now=NOW)
            assert action == "keep", ev
        snap = s.snapshot()
        assert snap["dropped_total"] == 0
        assert snap["kept_total"] == 1000


def test_p4_dropped_first():
    s = LoadShedder(capacity_per_sec=10, seed=1)
    actions = [s.decide({"severity": "debug"}, now=NOW)[0] for _ in range(100)]
    assert actions[:10] == ["keep"] * 10  # under capacity: kept
    assert set(actions[10:]) == {"drop"}  # over capacity: always dropped
    # mixed overload: P0 survives while P4 sheds
    s = LoadShedder(capacity_per_sec=10, seed=1)
    for _ in range(10):
        s.decide({"severity": "critical"}, now=NOW)
    p0_drops = sum(s.decide({"severity": "critical"}, now=NOW)[0] == "drop"
                   for _ in range(50))
    s2 = LoadShedder(capacity_per_sec=10, seed=1)
    for _ in range(10):
        s2.decide({"severity": "critical"}, now=NOW)
    p4_drops = sum(s2.decide({"severity": "debug"}, now=NOW)[0] == "drop"
                   for _ in range(50))
    assert p0_drops == 0
    assert p4_drops == 50


def test_sampling_rates_honored_statistically():
    s = LoadShedder(capacity_per_sec=5, sample_p2=0.5, sample_p3=0.1, seed=0)
    for _ in range(5):  # fill window
        s.decide({"type": "log"}, now=NOW)
    p2 = [s.decide({"type": "span"}, now=NOW)[0] for _ in range(4000)]
    rate2 = sum(a == "sample" for a in p2) / len(p2)
    assert abs(rate2 - 0.5) < 0.05, rate2
    s = LoadShedder(capacity_per_sec=5, sample_p2=0.5, sample_p3=0.1, seed=0)
    for _ in range(5):
        s.decide({"type": "log"}, now=NOW)
    p3 = [s.decide({"type": "log"}, now=NOW)[0] for _ in range(6000)]
    rate3 = sum(a == "sample" for a in p3) / len(p3)
    assert abs(rate3 - 0.1) < 0.04, rate3


def test_route_stable_and_uniform():
    ev = {"tenant_id": "acme", "service_id": "api", "trace_id": "t-1"}
    first = route(ev, 16)
    assert all(route(ev, 16) == first for _ in range(50))
    ev_notrace = {"tenant_id": "acme", "service_id": "api"}
    assert all(route(ev_notrace, 16) == route(ev_notrace, 16) for _ in range(10))
    assert 0 <= first < 16
    counts = [0] * 8
    for i in range(4000):
        counts[route({"tenant_id": "tenant-%d" % i, "service_id": "svc"}, 8)] += 1
    assert min(counts) > 0
    assert max(counts) / min(counts) < 3.0, counts
    try:
        route(ev, 0)
    except ValueError:
        pass
    else:
        raise AssertionError("route(n=0) must raise ValueError")


def test_hot_partition_flagged():
    assert hot_partition_report({0: 1000, 1: 10, 2: 10, 3: 10}) == [0]
    assert hot_partition_report([1000, 10, 10, 10]) == [0]
    assert hot_partition_report({0: 25, 1: 25, 2: 25, 3: 25}) == []
    assert hot_partition_report({}) == []
    assert hot_partition_report([0, 0, 0]) == []


def test_snapshot_shape_and_counters():
    s = LoadShedder(capacity_per_sec=10, sample_p2=0.5, sample_p3=0.1, seed=3)
    n = 60
    for i in range(n):
        kind = i % 4
        ev = ({"severity": "critical"} if kind == 0 else
              {"type": "span"} if kind == 1 else
              {"type": "log"} if kind == 2 else
              {"severity": "debug"})
        s.decide(ev, now=NOW)
    snap = s.snapshot()
    for key in ("queue_depth", "kept_total", "sampled_total",
                "dropped_total", "drop_reasons"):
        assert key in snap, key
    assert isinstance(snap["drop_reasons"], dict)
    assert (snap["kept_total"] + snap["sampled_total"] + snap["dropped_total"]) == n
    assert snap["queue_depth"] >= 0
    # window rollover resets per-second accounting
    s.decide({"type": "log"}, now=NOW + 5.0)
    assert s.snapshot()["queue_depth"] == 1
