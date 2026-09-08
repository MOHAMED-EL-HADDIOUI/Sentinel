"""Validate every K8s manifest parses and carries required keys."""
import pathlib
import yaml
base = pathlib.Path(__file__).resolve().parents[2] / "deploy" / "k8s"
docs = []
for f in sorted(base.rglob("*.yaml")):
    docs += [(f, d) for d in yaml.safe_load_all(f.read_text()) if d]
assert docs, "no manifests found"
for f, d in docs:
    if d.get("kind") == "Kustomization":
        assert "resources" in d, f
        continue
    assert "apiVersion" in d and "kind" in d, f
    assert "metadata" in d and "name" in d["metadata"], f
dep = [d for _, d in docs if d.get("kind") == "Deployment"]
assert dep, "no Deployment"
for d in dep:
    c = d["spec"]["template"]["spec"]["containers"][0]
    assert c.get("readinessProbe") and c.get("livenessProbe"), d["metadata"]["name"]
    assert c.get("resources", {}).get("requests"), d["metadata"]["name"]
hpa = [d for _, d in docs if d.get("kind") == "HorizontalPodAutoscaler"]
assert hpa and all("minReplicas" in d["spec"] for d in hpa)
print(f"manifests OK: {len(docs)} docs across {len(set(str(f) for f, _ in docs))} files")
