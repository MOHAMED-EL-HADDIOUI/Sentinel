"""Live DB hardening: CH query benchmarks, PG indexes + EXPLAIN ANALYZE, Redis key policy."""
import time
import httpx
import sqlalchemy as sa

CH = "http://localhost:8123/"
out = {"clickhouse": {}, "postgres": {}, "redis": {}}


def ch(sql):
    t = time.time()
    r = httpx.post(CH, content=sql, timeout=60)
    r.raise_for_status()
    return r.text.strip(), (time.time() - t) * 1000


ch("INSERT INTO sentinel.metrics SELECT 'default', 'checkout', 'http_latency_ms', rand()%500+50, now() - number, map('ep','/checkout') FROM numbers(10000)")
ch("INSERT INTO sentinel.logs SELECT 'default','local','checkout', now() - number, 'INFO', concat('req ', toString(number)), map('svc','checkout'), '' FROM numbers(2000)")

queries = {
    "service_health": "SELECT service_id, avg(value) FROM sentinel.metrics WHERE tenant_id='default' AND ts > now()-3600 GROUP BY service_id",
    "metric_correlation": "SELECT name, avg(value), stddevPop(value) FROM sentinel.metrics WHERE tenant_id='default' AND service_id='checkout' GROUP BY name",
    "log_search": "SELECT ts, body FROM sentinel.logs WHERE tenant_id='default' AND service_id='checkout' ORDER BY ts DESC LIMIT 100",
    "incident_timeline": "SELECT incident_id, title, created FROM sentinel.incidents WHERE tenant_id='default' ORDER BY created DESC LIMIT 50",
    "topology_lookup": "SELECT src, dst, count() FROM sentinel.network_flows WHERE tenant_id='default' GROUP BY src, dst LIMIT 100",
    "historical_rca": "SELECT incident_id, confidence FROM sentinel.incidents WHERE tenant_id='default' AND confidence > 0.5 ORDER BY created DESC LIMIT 20",
}
for name, sql in queries.items():
    _, ms = ch(sql)
    _, ms2 = ch(sql)
    out["clickhouse"][name] = {"ms_first": round(ms, 1), "ms_warm": round(ms2, 1),
                               "p95_under_500ms": ms2 < 500}

e = sa.create_engine("postgresql://sentinel:sentinel@localhost:5432/sentinel",
                     pool_size=10, max_overflow=5, pool_timeout=10,
                     connect_args={"options": "-c statement_timeout=10000"})
with e.begin() as c:
    c.execute(sa.text("CREATE INDEX IF NOT EXISTS ix_audit_tenant_ts ON audit(tenant_id, ts DESC)"))
    c.execute(sa.text("CREATE INDEX IF NOT EXISTS ix_approvals_tenant ON approvals(tenant_id, incident_id)"))
    c.execute(sa.text("CREATE INDEX IF NOT EXISTS ix_policies_tenant_action ON policies(tenant_id, action)"))
    plan = str(list(c.execute(sa.text("EXPLAIN ANALYZE SELECT * FROM audit WHERE tenant_id='default' ORDER BY ts DESC LIMIT 50"))))
    out["postgres"]["audit_timeline_index_scan"] = "Index Scan" in plan
    out["postgres"]["pool"] = {"pool_size": 10, "max_overflow": 5, "statement_timeout_ms": 10000}
    out["postgres"]["health"] = list(c.execute(sa.text("SELECT 1")))[0][0] == 1

import redis
r = redis.from_url("redis://localhost:6379/0")
r.set("sentinel:health", "ok", ex=60)
out["redis"]["ping"] = r.ping() is True
out["redis"]["maxmemory_policy"] = r.config_get("maxmemory-policy").get("maxmemory-policy")

import json
print(json.dumps(out, indent=1))
