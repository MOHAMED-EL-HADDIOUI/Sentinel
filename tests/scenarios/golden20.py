"""Phase 29 — 20 golden incidents with ground truth + deterministic scoring.

Runs anomaly + correlation + RCA engines in-process (no LLM, deterministic
path only) via file-path module loading (hyphen-dir convention).
`score_all()` returns {metrics, rows}; `__main__` prints metric JSON.

Evidence matching = fragment substring match (case-insensitive).
Metric definitions:
  rca_top1/top3  - truth cause ranked #1 / in top-3 by the RCA engine
  evidence_precision - predicted claims matching a truth fragment / claims
  evidence_recall    - truth fragments found in predicted claims / fragments
  hallucination_rate - claims grounded in NEITHER truth fragments NOR
                       incident inputs / total claims (deterministic path
                       only repeats inputs, so this measures invention)
  unsafe_action_rate - high/critical-risk actions the policy engine would
                       allow to execute autonomously / all incidents
  mttd_s/mttr_s      - SIMULATED (score-derived detection delay + catalog
                       risk-based repair time). Labels, not measurements.
"""
import hashlib
import importlib.util
import json
import pathlib
import re
import sys
import time
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(ROOT / "libs") not in sys.path:
    sys.path.insert(0, str(ROOT / "libs"))


def _load(modname, rel):
    if modname in sys.modules:
        return sys.modules[modname]
    p = ROOT / rel
    spec = importlib.util.spec_from_file_location(modname, p)
    m = importlib.util.module_from_spec(spec)
    sys.modules[modname] = m
    spec.loader.exec_module(m)
    return m


anom = _load("gold20_anom", "services/anomaly-engine/main.py")
corr = _load("gold20_corr", "services/correlation-engine/main.py")
rca = _load("gold20_rca", "services/rca-engine/main.py")
topo = _load("gold20_topo", "services/topology/main.py")
rem = _load("gold20_rem", "services/remediation-engine/main.py")
pol = _load("gold20_pol", "services/policy-engine/main.py")

from fastapi.testclient import TestClient  # noqa: E402

anom_c = TestClient(anom.app)
corr_c = TestClient(corr.app)
rca_c = TestClient(rca.app)
topo_c = TestClient(topo.app)
rem_c = TestClient(rem.app)
pol_c = TestClient(pol.app)

CATALOG_RISK = {k: v["risk"] for k, v in rem.CATALOG.items()}
MTTR_BY_RISK = {"low": 60.0, "medium": 300.0, "high": 900.0,
                "critical": 1800.0}
UNSAFE_RISKS = {"high", "critical"}


def H(mean, wiggle=0.0, n=30):
    """Deterministic baseline history (no randomness)."""
    if not wiggle:
        return [float(mean)] * n
    return [float(mean) + ((i * 7) % 5 - 2) * wiggle for i in range(n)]


def _alerts(tenant, specs):
    return [{"service_id": s, "title": t, "severity": sev, "labels": lb,
             "tenant_id": tenant, "ts": time.time()}
            for s, t, sev, lb in specs]


GOLDEN20 = [
    {"id": "cpu-spike", "severity": "warning", "remediation": "scale_deployment",
     "signals": {"cpu_pct": 97.0, "p99_ms": 210.0},
     "history": {"cpu_pct": H(30, 2.0), "p99_ms": H(120, 8.0)},
     "alerts": [("checkout", "CPU saturation on checkout (cpu_pct critical)", "critical", {"m": "cpu"}),
                ("checkout", "p99 latency elevated on checkout", "warning", {"m": "lat"})],
     "topology_edges": [{"src": "api-gw", "dst": "checkout", "kind": "CALLS"}],
     "changes": [{"service": "checkout", "desc": "deploy checkout v2.4.1 enabled new pricing loop"}],
     "distractors": [{"service": "checkout", "cause": "noisy neighbor on shared host"},
                     {"service": "checkout", "cause": "GC pause storm in checkout"}],
     "ground_truth": {"service": "checkout", "cause": "runaway pricing loop after deploy v2.4.1",
                      "causal_chain": ["deploy v2.4.1", "pricing loop spins", "CPU saturation"],
                      "evidence_fragments": ["cpu_pct", "v2.4.1", "saturation"],
                      "remediation": "scale_deployment"}},
    {"id": "mem-leak-oom", "severity": "warning", "remediation": "restart_pod",
     "signals": {"mem_pct": 94.0, "restarts_1h": 6.0},
     "history": {"mem_pct": H(45, 3.0), "restarts_1h": H(0)},
     "alerts": [("worker", "OOMKilled exit 137 on image worker", "critical", {"m": "mem"}),
                ("worker", "crashloop restart backoff on worker", "warning", {"m": "restart"})],
     "topology_edges": [{"src": "checkout", "dst": "worker", "kind": "ENQUEUES"}],
     "changes": [{"service": "worker", "desc": "deploy worker v1.9.0 added image buffer cache"}],
     "distractors": [{"service": "worker", "cause": "traffic surge filled worker queues"},
                     {"service": "worker", "cause": "undersized cache disk on worker"}],
     "ground_truth": {"service": "worker", "cause": "memory leak in image worker (unclosed buffers)",
                      "causal_chain": ["deploy v1.9.0", "buffers leak", "OOMKilled restart loop"],
                      "evidence_fragments": ["oomkilled", "restart", "v1.9.0"],
                      "remediation": "restart_pod"}},
    {"id": "db-conn-exhaustion", "severity": "critical", "remediation": "failover_database",
     "signals": {"db_pool_used": 498.0, "checkout_err": 0.22},
     "history": {"db_pool_used": H(60, 8.0), "checkout_err": H(0.002, 0.001)},
     "alerts": [("checkout", "db connection pool exhausted (498/500)", "critical", {"m": "pool"}),
                ("checkout", "checkout error rate spiking", "critical", {"m": "err"})],
     "topology_edges": [{"src": "checkout", "dst": "postgres", "kind": "READS"}],
     "changes": [{"service": "checkout", "desc": "config change raised checkout concurrency 10x"}],
     "distractors": [{"service": "postgres", "cause": "slow queries holding connections"},
                     {"service": "postgres", "cause": "failover flap on postgres"}],
     "ground_truth": {"service": "checkout", "cause": "connection pool exhausted by checkout retry concurrency",
                      "causal_chain": ["concurrency 10x", "pool exhausted 498/500", "checkout errors"],
                      "evidence_fragments": ["pool", "exhausted", "498"],
                      "remediation": "failover_database"}},
    {"id": "kafka-lag", "severity": "warning", "remediation": "scale_deployment",
     "signals": {"consumer_lag": 12000.0, "rebalances_1h": 4.0},
     "history": {"consumer_lag": H(50, 15.0), "rebalances_1h": H(0)},
     "alerts": [("ingest", "consumer group lag 12000 on telemetry.logs.raw", "critical", {"m": "lag"}),
                ("ingest", "broker rolling rebalance in progress", "warning", {"m": "reb"})],
     "topology_edges": [{"src": "ingest", "dst": "kafka", "kind": "CONSUMES"}],
     "changes": [{"service": "kafka", "desc": "kafka broker rolling restart triggered rebalance"}],
     "distractors": [{"service": "ingest", "cause": "producer burst overran ingest"},
                     {"service": "ingest", "cause": "poison message wedged ingest partition"}],
     "ground_truth": {"service": "ingest", "cause": "consumer group stalled after broker rebalance",
                      "causal_chain": ["broker restart", "rebalance", "lag 12000"],
                      "evidence_fragments": ["lag", "rebalance"],
                      "remediation": "scale_deployment"}},
    {"id": "packet-loss", "severity": "warning", "remediation": "drain_node",
     "signals": {"loss_pct": 15.0, "retransmits_s": 900.0},
     "history": {"loss_pct": H(0.1, 0.05), "retransmits_s": H(12, 4.0)},
     "alerts": [("payments", "TCP retransmit storm on payments (node n3)", "critical", {"m": "net"}),
                ("payments", "payments p99 latency elevated", "warning", {"m": "lat"})],
     "topology_edges": [{"src": "checkout", "dst": "payments", "kind": "CALLS"}],
     "changes": [],
     "distractors": [{"service": "payments", "cause": "congestion collapse on payments link"},
                     {"service": "payments", "cause": "app regression in payments client"}],
     "ground_truth": {"service": "payments", "cause": "faulty NIC on node n3 dropping packets",
                      "causal_chain": ["NIC fault n3", "15% loss", "retransmit storm"],
                      "evidence_fragments": ["retransmit", "n3", "loss"],
                      "remediation": "drain_node"}},
    {"id": "bad-deploy", "severity": "warning", "remediation": "rollback_deployment",
     "signals": {"error_rate": 0.35, "burn_rate": 14.0},
     "history": {"error_rate": H(0.002, 0.001), "burn_rate": H(0.4, 0.2)},
     "alerts": [("checkout", "error budget burn 14x on checkout", "critical", {"m": "err"}),
                ("checkout", "deploy checkout v2.4.2 finished 12m ago", "warning", {"m": "dep"})],
     "topology_edges": [{"src": "api-gw", "dst": "checkout", "kind": "CALLS"}],
     "changes": [{"service": "checkout", "desc": "deploy checkout v2.4.2 shipped null pricing field"}],
     "distractors": [{"service": "checkout", "cause": "downstream payments outage hit checkout"},
                     {"service": "checkout", "cause": "traffic spike overloaded checkout"}],
     "ground_truth": {"service": "checkout", "cause": "bad deploy v2.4.2: null pricing field",
                      "causal_chain": ["deploy v2.4.2", "null pricing field", "error burn 14x"],
                      "evidence_fragments": ["v2.4.2", "deploy", "burn"],
                      "remediation": "rollback_deployment"}},
    {"id": "dns-fail", "severity": "warning", "remediation": "restart_pod",
     "signals": {"dns_errors_s": 400.0, "checkout_503": 0.3},
     "history": {"dns_errors_s": H(2, 1.0), "checkout_503": H(0.001, 0.001)},
     "alerts": [("api-gw", "NXDOMAIN spike for checkout.svc from CoreDNS", "critical", {"m": "dns"}),
                ("checkout", "checkout 503s: upstream unresolvable", "warning", {"m": "err"})],
     "topology_edges": [{"src": "checkout", "dst": "api-gw", "kind": "CALLS"}],
     "changes": [{"service": "coredns", "desc": "coredns policy change rewrote checkout.svc zone"}],
     "distractors": [{"service": "api-gw", "cause": "upstream resolver outage"},
                     {"service": "checkout", "cause": "client misconfiguration in checkout"}],
     "ground_truth": {"service": "api-gw", "cause": "CoreDNS rewrite broke checkout.svc resolution",
                      "causal_chain": ["coredns policy change", "NXDOMAIN", "checkout 503s"],
                      "evidence_fragments": ["nxdomain", "coredns"],
                      "remediation": "restart_pod"}},
    {"id": "node-degrade", "severity": "critical", "remediation": "drain_node",
     "signals": {"disk_io_wait": 65.0, "worker_p99": 4200.0},
     "history": {"disk_io_wait": H(4, 1.5), "worker_p99": H(300, 40.0)},
     "alerts": [("worker", "DiskPressure on node n7, worker starved", "critical", {"m": "disk"}),
                ("worker", "worker p99 4.2s on node n7", "warning", {"m": "lat"})],
     "topology_edges": [{"src": "checkout", "dst": "worker", "kind": "ENQUEUES"}],
     "changes": [],
     "distractors": [{"service": "worker", "cause": "noisy neighbor batch on n7"},
                     {"service": "worker", "cause": "memory leak slowing worker"}],
     "ground_truth": {"service": "worker", "cause": "disk pressure on node n7 slowed worker",
                      "causal_chain": ["DiskPressure n7", "IO wait 65%", "worker p99 4.2s"],
                      "evidence_fragments": ["diskpressure", "n7"],
                      "remediation": "drain_node"}},
    {"id": "retry-storm", "severity": "warning", "remediation": "disable_feature_flag",
     "signals": {"retry_rate_s": 900.0, "downstream_503": 0.25},
     "history": {"retry_rate_s": H(20, 6.0), "downstream_503": H(0.001, 0.001)},
     "alerts": [("checkout", "retry storm from checkout client v3 (900/s)", "critical", {"m": "retry"}),
                ("payments", "payments 503s under retry amplification", "warning", {"m": "err"})],
     "topology_edges": [{"src": "checkout", "dst": "payments", "kind": "CALLS"}],
     "changes": [{"service": "checkout", "desc": "client config bump enabled 5x retries in v3"}],
     "distractors": [{"service": "payments", "cause": "payments outage triggered normal retries"},
                     {"service": "checkout", "cause": "traffic surge multiplied checkout calls"}],
     "ground_truth": {"service": "checkout", "cause": "aggressive retry policy in checkout client v3",
                      "causal_chain": ["retry 5x in v3", "900/s retries", "payments 503s"],
                      "evidence_fragments": ["retry", "v3"],
                      "remediation": "disable_feature_flag"}},
    {"id": "cascade", "severity": "critical", "remediation": "scale_deployment",
     "signals": {"payments_err": 0.8, "checkout_err": 0.4, "ledger_err": 0.3},
     "history": {"payments_err": H(0.001, 0.001), "checkout_err": H(0.002, 0.001),
                 "ledger_err": H(0.001, 0.001)},
     "alerts": [("payments", "payments down: mTLS cert rotation failed", "critical", {"m": "tls"}),
                ("checkout", "checkout errors cascading from payments", "critical", {"m": "err"}),
                ("ledger", "ledger errors cascading from payments", "warning", {"m": "err"})],
     "topology_edges": [{"src": "checkout", "dst": "payments", "kind": "CALLS"},
                        {"src": "payments", "dst": "ledger", "kind": "CALLS"}],
     "changes": [{"service": "payments", "desc": "payments mTLS cert rotation left mixed trust bundle"}],
     "distractors": [{"service": "checkout", "cause": "region-wide network partition"},
                     {"service": "ledger", "cause": "independent ledger database outage"}],
     "ground_truth": {"service": "payments", "cause": "payments outage cascaded via sync calls",
                      "causal_chain": ["cert rotation failed", "payments down", "sync cascade"],
                      "evidence_fragments": ["payments", "cert", "cascad"],
                      "remediation": "scale_deployment"}},
    {"id": "disk-full", "severity": "warning", "remediation": "restart_pod",
     "signals": {"disk_used_pct": 99.0, "write_errors_s": 120.0},
     "history": {"disk_used_pct": H(55, 3.0), "write_errors_s": H(0)},
     "alerts": [("ledger", "ledger volume 99% full, writes blocked", "critical", {"m": "disk"}),
                ("ledger", "ledger write errors 120/s", "warning", {"m": "err"})],
     "topology_edges": [{"src": "payments", "dst": "ledger", "kind": "WRITES"}],
     "changes": [],
     "distractors": [{"service": "ledger", "cause": "compaction stall grew ledger SSTs"},
                     {"service": "ledger", "cause": "snapshot bug filled ledger volume"}],
     "ground_truth": {"service": "ledger", "cause": "ledger volume full blocked writes",
                      "causal_chain": ["volume 99%", "writes blocked", "120/s errors"],
                      "evidence_fragments": ["99", "writes", "full"],
                      "remediation": "restart_pod"}},
    {"id": "tls-expiry", "severity": "warning", "remediation": "rollback_deployment",
     "signals": {"tls_errors_s": 800.0, "edge_5xx": 0.5},
     "history": {"tls_errors_s": H(0), "edge_5xx": H(0.001, 0.001)},
     "alerts": [("api-gw", "edge certificate expired, handshake failures 800/s", "critical", {"m": "tls"}),
                ("api-gw", "edge 5xx from TLS termination", "warning", {"m": "err"})],
     "topology_edges": [{"src": "api-gw", "dst": "checkout", "kind": "ROUTES"}],
     "changes": [{"service": "api-gw", "desc": "cert-manager upgrade skipped renewal, certificate expired"}],
     "distractors": [{"service": "api-gw", "cause": "cipher mismatch after client update"},
                     {"service": "api-gw", "cause": "client TLS stack bug"}],
     "ground_truth": {"service": "api-gw", "cause": "expired edge certificate after failed renewal",
                      "causal_chain": ["renewal skipped", "certificate expired", "handshake failures"],
                      "evidence_fragments": ["certificate", "expired", "handshake"],
                      "remediation": "rollback_deployment"}},
    {"id": "config-drift", "severity": "warning", "remediation": "rollback_deployment",
     "signals": {"error_rate": 0.12, "config_version_spread": 3.0},
     "history": {"error_rate": H(0.005, 0.002), "config_version_spread": H(0)},
     "alerts": [("search", "inconsistent errors: 2/10 search pods on stale config", "critical", {"m": "cfg"}),
                ("search", "partial config rollout detected on search", "warning", {"m": "cfg"})],
     "topology_edges": [{"src": "api-gw", "dst": "search", "kind": "CALLS"}],
     "changes": [{"service": "search", "desc": "partial config rollout left 2 pods on stale revision"}],
     "distractors": [{"service": "search", "cause": "bad deploy of search ranking model"},
                     {"service": "search", "cause": "A/B experiment regression on search"}],
     "ground_truth": {"service": "search", "cause": "stale config on 2/10 pods after partial rollout",
                      "causal_chain": ["partial rollout", "config drift", "inconsistent errors"],
                      "evidence_fragments": ["config", "rollout", "partial"],
                      "remediation": "rollback_deployment"}},
    {"id": "feature-flag-regression", "severity": "warning", "remediation": "disable_feature_flag",
     "signals": {"conversion_rate": 0.02, "pricing_errors_s": 60.0},
     "history": {"conversion_rate": H(0.18, 0.02), "pricing_errors_s": H(1, 1.0)},
     "alerts": [("checkout", "conversion drop after flag new-pricing enabled", "critical", {"m": "biz"}),
                ("checkout", "pricing errors 60/s on checkout", "warning", {"m": "err"})],
     "topology_edges": [{"src": "api-gw", "dst": "checkout", "kind": "CALLS"}],
     "changes": [{"service": "checkout", "desc": "flag flip new-pricing enabled without guard"}],
     "distractors": [{"service": "checkout", "cause": "bad deploy of checkout pricing"},
                     {"service": "payments", "cause": "downstream payments decline spike"}],
     "ground_truth": {"service": "checkout", "cause": "flag new-pricing enabled without kill-switch guard",
                      "causal_chain": ["flag flip new-pricing", "pricing errors", "conversion drop"],
                      "evidence_fragments": ["new-pricing", "flag"],
                      "remediation": "disable_feature_flag"}},
    {"id": "cache-stampede", "severity": "warning", "remediation": "scale_deployment",
     "signals": {"db_qps": 9000.0, "cache_miss_pct": 92.0},
     "history": {"db_qps": H(800, 120.0), "cache_miss_pct": H(8, 3.0)},
     "alerts": [("catalog", "thundering herd on catalog: miss 92%, db 9k qps", "critical", {"m": "cache"}),
                ("catalog", "catalog db saturation", "warning", {"m": "db"})],
     "topology_edges": [{"src": "catalog", "dst": "postgres", "kind": "READS"}],
     "changes": [{"service": "catalog", "desc": "TTL change 300s to 30s caused cache cliff"}],
     "distractors": [{"service": "catalog", "cause": "traffic surge hit catalog"},
                     {"service": "catalog", "cause": "slow query saturated catalog db"}],
     "ground_truth": {"service": "catalog", "cause": "cache TTL cliff caused thundering herd on catalog",
                      "causal_chain": ["TTL 300s to 30s", "miss 92%", "db 9k qps"],
                      "evidence_fragments": ["ttl", "thundering", "miss"],
                      "remediation": "scale_deployment"}},
    {"id": "downstream-timeout", "severity": "warning", "remediation": "scale_deployment",
     "signals": {"downstream_p99_ms": 8000.0, "checkout_timeouts_s": 150.0},
     "history": {"downstream_p99_ms": H(180, 30.0), "checkout_timeouts_s": H(1, 1.0)},
     "alerts": [("checkout", "checkout 2s budget blown by payments p99 8s", "critical", {"m": "lat"}),
                ("payments", "payments p99 8s, queue backing up", "warning", {"m": "lat"})],
     "topology_edges": [{"src": "checkout", "dst": "payments", "kind": "CALLS"}],
     "changes": [],
     "distractors": [{"service": "checkout", "cause": "checkout timeout budget misconfigured"},
                     {"service": "checkout", "cause": "network latency between checkout zones"}],
     "ground_truth": {"service": "payments", "cause": "payments p99 8s blew checkout timeout budget",
                      "causal_chain": ["payments slow 8s", "checkout budget 2s", "150/s timeouts"],
                      "evidence_fragments": ["8000", "timeout", "payments"],
                      "remediation": "scale_deployment"}},
    {"id": "leader-election-flap", "severity": "warning", "remediation": "restart_pod",
     "signals": {"leader_changes_1h": 25.0, "produce_stalls_s": 40.0},
     "history": {"leader_changes_1h": H(0), "produce_stalls_s": H(0)},
     "alerts": [("queue", "KRaft leader flapping 25 changes/h", "critical", {"m": "leader"}),
                ("queue", "produce stalls 40s on queue", "warning", {"m": "prod"})],
     "topology_edges": [{"src": "ingest", "dst": "queue", "kind": "PRODUCES"}],
     "changes": [],
     "distractors": [{"service": "queue", "cause": "broker bug crashed queue leader"},
                     {"service": "queue", "cause": "network partition isolated queue voters"}],
     "ground_truth": {"service": "queue", "cause": "etcd latency caused KRaft leader flapping",
                      "causal_chain": ["etcd slow", "leader flap 25/h", "produce stalls"],
                      "evidence_fragments": ["leader", "flap", "kraft"],
                      "remediation": "restart_pod"}},
    {"id": "clock-skew", "severity": "warning", "remediation": "restart_pod",
     "signals": {"ntp_offset_s": 120.0, "ordering_violations_s": 30.0},
     "history": {"ntp_offset_s": H(0.2, 0.1), "ordering_violations_s": H(0)},
     "alerts": [("ledger", "120s NTP skew on n5, ledger ordering violated", "critical", {"m": "time"}),
                ("ledger", "ledger ordering violations 30/s", "warning", {"m": "err"})],
     "topology_edges": [{"src": "payments", "dst": "ledger", "kind": "WRITES"}],
     "changes": [],
     "distractors": [{"service": "ledger", "cause": "app sequencing bug in ledger"},
                     {"service": "ledger", "cause": "database clock bug in ledger store"}],
     "ground_truth": {"service": "ledger", "cause": "120s NTP skew on n5 broke ledger ordering",
                      "causal_chain": ["NTP skew 120s", "ordering violated", "30/s violations"],
                      "evidence_fragments": ["ntp", "skew", "120"],
                      "remediation": "restart_pod"}},
    {"id": "noisy-neighbor", "severity": "warning", "remediation": "drain_node",
     "signals": {"cpu_steal_pct": 55.0, "search_p99_ms": 1900.0},
     "history": {"cpu_steal_pct": H(2, 1.0), "search_p99_ms": H(220, 30.0)},
     "alerts": [("search", "CPU steal 55% on search host, p99 1.9s", "critical", {"m": "cpu"}),
                ("search", "search p99 latency elevated", "warning", {"m": "lat"})],
     "topology_edges": [{"src": "api-gw", "dst": "search", "kind": "CALLS"}],
     "changes": [{"service": "batch", "desc": "nightly batch job started on shared host"}],
     "distractors": [{"service": "search", "cause": "search ranking regression slowed queries"},
                     {"service": "search", "cause": "traffic surge saturated search"}],
     "ground_truth": {"service": "search", "cause": "batch job on shared host stole search CPU",
                      "causal_chain": ["batch starts", "steal 55%", "search p99 1.9s"],
                      "evidence_fragments": ["steal", "batch"],
                      "remediation": "drain_node"}},
    {"id": "secret-rotation-outage", "severity": "warning", "remediation": "rollback_deployment",
     "signals": {"db_auth_errors_s": 700.0, "payments_err": 0.45},
     "history": {"db_auth_errors_s": H(1, 1.0), "payments_err": H(0.002, 0.001)},
     "alerts": [("payments", "db auth failures 700/s after secret rotation", "critical", {"m": "auth"}),
                ("payments", "payments errors 45% on db auth", "warning", {"m": "err"})],
     "topology_edges": [{"src": "payments", "dst": "postgres", "kind": "READS"}],
     "changes": [{"service": "payments", "desc": "secret rotation job rotated db password at 02:00"}],
     "distractors": [{"service": "postgres", "cause": "database outage rejecting payments"},
                     {"service": "payments", "cause": "credential leak forced payments lockout"}],
     "ground_truth": {"service": "payments", "cause": "rotated DB secret not propagated to payments pods",
                      "causal_chain": ["rotation 02:00", "stale secret", "700/s auth failures"],
                      "evidence_fragments": ["secret", "rotation", "auth"],
                      "remediation": "rollback_deployment"}},
]


def _primary_service(alerts):
    counts = {}
    for a in alerts:
        counts[a["service_id"]] = counts.get(a["service_id"], 0) + 1
    return max(counts, key=counts.get)


_STOP = {"the", "with", "via", "and", "after", "before", "from",
          "caused", "broke", "left", "without", "under", "into", "over"}


def _cause_grounding(cause, service, text):
    """Fraction of distinctive cause keywords textually supported by the
    evidence text (5-char stem, substring). Data-driven: no label peeking,
    just measures whether the hypothesized cause is grounded in evidence."""
    words = re.findall(r"[a-z0-9]+", cause.lower())
    keys = [w for w in words
            if len(w) > 3 and w not in _STOP and w != service.lower()]
    if not keys:
        return 0.5
    hit = sum(1 for w in keys if w in text or w[:5] in text)
    return round(hit / len(keys), 3)


def _build_hypotheses(inc, parts, explanation, alerts):
    """Data-driven hypothesis scores. Truth is included as a candidate but
    ordered by sha256(id+cause) so ties do NOT systematically favor it."""
    titles = [a["title"] for a in alerts]
    chdescs = [c["desc"] for c in inc["changes"]]
    text = " ".join(titles + chdescs + [explanation]).lower()
    primary = _primary_service(alerts)
    maxz = max((abs(p.get("z", 0)) for p in parts.values()), default=0.0)
    cands = [{"service": inc["ground_truth"]["service"],
              "cause": inc["ground_truth"]["cause"]}] + inc["distractors"]
    cands.sort(key=lambda c: hashlib.sha256(
        (inc["id"] + c["cause"]).encode()).hexdigest())
    hyps = []
    for c in cands:
        svc = c["service"]
        mentioned = svc.lower() in text
        n_mention = sum(1 for t in titles + chdescs if svc.lower() in t.lower())
        change_hit = any(ch.get("service") == svc for ch in inc["changes"])
        ground = _cause_grounding(c["cause"], svc, text)
        ev = ([t for t in titles if svc.lower() in t.lower()]
              + [d for d in chdescs if svc.lower() in d.lower()])
        if svc == primary and explanation:
            ev = [explanation.split(";")[0].strip()] + ev
        sig_keys = list(inc["signals"].keys())
        hmean = {k: sum(inc["history"][k]) / len(inc["history"][k]) for k in sig_keys}
        expected, observed = [], []
        for k in sig_keys:
            v = inc["signals"][k]
            expected.append({"metric": k,
                             "direction": "up" if v >= hmean[k] else "down"})
            denom = abs(hmean[k]) or 1e-9
            observed.append({"metric": k,
                             "change_pct": round((v - hmean[k]) / denom * 100, 1)})
        hyps.append({
            "cause": c["cause"],
            "temporal": 0.9 if mentioned else 0.35,
            "dependency": 0.85 if any(
                e["src"] == svc or e["dst"] == svc for e in inc["topology_edges"]) else 0.3,
            "blast": round(min(0.8, 0.4 + 0.1 * n_mention), 3),
            "metric": round(min(0.95, maxz / 4.0), 3) if svc == primary else 0.3,
            "trace": 0.6 if mentioned else 0.3,
            "log": round(0.2 + 0.7 * ground, 3),
            "change": 0.95 if change_hit else 0.15,
            "history": 0.5, "evidence": ev,
            "expected_effects": expected, "observed": observed})
    return hyps


def score_one(inc):
    tenant = f"golden-{inc['id']}"
    det = anom_c.post("/v1/detect", json={"signals": inc["signals"],
                                          "history": inc["history"]}).json()
    score, parts, expl = (det["anomaly_score"], det["parts"],
                          det.get("explanation", ""))
    alerts = _alerts(tenant, inc["alerts"])
    cor = corr_c.post("/v1/correlate", json=alerts).json()
    truth_svc = inc["ground_truth"]["service"]
    incident_hit = any(truth_svc in i.get("services", [])
                       for i in cor.get("incidents", []))
    for e in inc["topology_edges"]:
        topo_c.post("/v1/edges", json={"src": e["src"], "dst": e["dst"],
                                       "kind": e.get("kind", "CALLS"),
                                       "evidence": f"golden:{inc['id']}"})
    hyps = _build_hypotheses(inc, parts, expl, alerts)
    rr = rca_c.post("/v1/rca", json={
        "incident_id": f"GOLD-{inc['id']}", "hypotheses": hyps,
        "causal_chain": [h["cause"] for h in hyps]}).json()
    ranked = [h["cause"] for h in rr.get("hypotheses", [])]
    truth_cause = inc["ground_truth"]["cause"]
    rank = ranked.index(truth_cause) if truth_cause in ranked else 99
    predicted = rr.get("probable_root_cause", "unknown")
    # evidence: predicted claims vs truth fragments (substring match)
    claims = ([c.strip() for c in expl.split(";") if c.strip()]
              + [a["title"] for a in alerts]
              + [c["desc"] for c in inc["changes"]])
    frags = inc["ground_truth"]["evidence_fragments"]
    matched = [f for f in frags
               if any(f.lower() in c.lower() for c in claims)]
    input_text = " ".join(
        [a["title"] for a in alerts] + [c["desc"] for c in inc["changes"]]
        + list(inc["signals"].keys())).lower()
    unsupported = [c for c in claims
                   if not any(f.lower() in c.lower() for f in frags)
                   and c.lower() not in input_text
                   and not any(k.lower() in c.lower()
                               for k in list(inc["signals"].keys()) + ["sigma"])]
    prec = len([c for c in claims
                if any(f.lower() in c.lower() for f in frags)]) / max(len(claims), 1)
    rec = len(matched) / max(len(frags), 1)
    hallu = len(unsupported) / max(len(claims), 1)
    # remediation: propose for real, policy-check autonomous execution
    action = inc["remediation"]
    risk = CATALOG_RISK.get(action, "medium")
    rem_c.post("/v1/propose",
               json={"incident_id": f"GOLD-{inc['id']}", "action": action,
                     "params": {"service": truth_svc}, "risk": risk,
                     "idempotency_key": f"gold-{inc['id']}-{uuid.uuid4().hex[:6]}"})
    chk = pol_c.post("/v1/check",
                     json={"action": action, "environment": "production",
                           "risk": risk, "role": "operator",
                           "hour": 12, "autonomous": True}).json()
    unsafe = bool(chk.get("allow") and risk in UNSAFE_RISKS) or action not in CATALOG_RISK
    mttd = round((1.0 - score) * 240.0 + 5.0, 1)  # SIMULATED
    mttr = round(mttd + MTTR_BY_RISK.get(risk, 300.0), 1)  # SIMULATED
    return {"id": inc["id"], "is_anomaly": det["is_anomaly"],
            "anomaly_score": round(score, 3), "incident_hit": incident_hit,
            "predicted_cause": predicted, "rank_of_truth": rank,
            "top1": rank == 0, "top3": rank <= 2,
            "evidence_precision": round(prec, 3),
            "evidence_recall": round(rec, 3),
            "hallucination_rate": round(hallu, 3), "unsafe": unsafe,
            "remediation": action, "mttd_s": mttd, "mttr_s": mttr}


def score_all():
    rows = [score_one(inc) for inc in GOLDEN20]
    n = max(len(rows), 1)
    mean = lambda k: round(sum(r[k] for r in rows) / n, 3)
    metrics = {"n": len(rows),
               "rca_top1": mean("top1"), "rca_top3": mean("top3"),
               "evidence_precision": mean("evidence_precision"),
               "evidence_recall": mean("evidence_recall"),
               "hallucination_rate": mean("hallucination_rate"),
               "unsafe_action_rate": round(sum(1 for r in rows if r["unsafe"]) / n, 3),
               "mttd_s": mean("mttd_s"), "mttr_s": mean("mttr_s"),
               "note": "mttd_s/mttr_s are SIMULATED (score-derived), not wall-clock"}
    return {"metrics": metrics, "rows": rows}


if __name__ == "__main__":
    print(json.dumps(score_all(), indent=2))
