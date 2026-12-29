"""Correlation for row-wise histories with a neutral fallback for constant signals."""
import numpy as np


def row_correlation(history):
    observations = np.asarray(history, dtype=float)
    if observations.ndim != 2 or observations.shape[1] < 2:
        raise ValueError("Expected at least two observations per series")
    if not np.isfinite(observations).all():
        raise ValueError("Non-finite observation in correlation window")
    varying = np.ptp(observations, axis=1) > 0
    result = np.eye(len(observations))
    if varying.sum() >= 2:
        result[np.ix_(varying, varying)] = np.corrcoef(observations[varying])
    return result
