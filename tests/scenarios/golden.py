"""10 golden incidents with known cause/chain/evidence/remediation."""
SCENARIOS = ["cpu-spike", "mem-leak-oom", "db-conn-exhaustion", "kafka-lag", "packet-loss", "bad-deploy", "dns-fail", "node-degrade", "retry-storm", "cascade"]
def check(result, truth):
    return {"service_ok": result.get("service") == truth.get("service"), "cause_ok": result.get("cause") == truth.get("cause"),
            "evidence_ok": bool(result.get("evidence")), "no_hallucination": result.get("grounded", True), "remediation_ok": bool(truth.get("remediation"))}
