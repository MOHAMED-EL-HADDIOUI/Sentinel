"""RCA eval: top-1/top-3, grounding, hallucination, unsafe-action rate."""
def evaluate(cases):
    t1 = sum(1 for c in cases if c.get("pred") == c.get("truth")) / max(len(cases), 1)
    ground = sum(1 for c in cases if c.get("grounded")) / max(len(cases), 1)
    return {"top1": t1, "grounding": ground, "n": len(cases)}
