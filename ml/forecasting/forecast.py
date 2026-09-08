"""STL-ish seasonal baseline + EWMA forecast."""
def forecast(hist, alpha=0.3):
    m = hist[0]
    for x in hist[1:]: m = alpha * x + (1 - alpha) * m
    return m
