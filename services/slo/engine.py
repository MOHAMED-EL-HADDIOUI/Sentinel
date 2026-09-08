"""SLO/SLI/error-budget/burn-rate/forecast."""
def burn_rate(err, budget=0.001): return err / budget
def remaining(consumed, total=1.0): return max(0.0, total - consumed)
def forecast_exhaustion(burn, rem): return rem / burn if burn > 0 else float("inf")
