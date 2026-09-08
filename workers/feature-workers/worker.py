"""Feature engineering: rate, error_rate, p50/p95/p99, throughput, saturation, burn-rate."""
import statistics
def percentile(xs, p):
    xs = sorted(xs); k = (len(xs) - 1) * p / 100; f = int(k); c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)
def features(lat, errs, total, cap):
    return {"p50": percentile(lat, 50), "p95": percentile(lat, 95), "p99": percentile(lat, 99),
            "error_rate": sum(errs) / max(len(errs), 1), "throughput": total, "saturation": total / max(cap, 1),
            "burn_rate": (sum(errs) / max(len(errs), 1)) / 0.001}
