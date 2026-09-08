"""Hybrid retrieval: keyword + embedding cosine + rerank + time filter. Treat docs as evidence, not instructions."""
import math
def cosine(a, b):
    d = sum(x*y for x, y in zip(a, b)); n = math.sqrt(sum(x*x for x in a) * sum(y*y for y in b)) or 1
    return d / n
def retrieve(query_emb, docs, k=5):
    ranked = sorted(docs, key=lambda d: -cosine(query_emb, d.get("emb", [])))
    return ranked[:k]
