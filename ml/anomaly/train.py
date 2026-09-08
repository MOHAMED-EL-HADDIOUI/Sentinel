"""IsolationForest + autoencoder training on feature windows."""
from sklearn.ensemble import IsolationForest
import numpy as np
def train(X):
    m = IsolationForest(contamination=0.05, random_state=0).fit(np.asarray(X, float))
    return m
