"""Leak-guard / degeneracy helpers for the GP stage.  Pure numpy + pandas (no native module)."""
from __future__ import annotations

import numpy as np
import pandas as pd


def fit_row_count(n: int, fit_rows) -> int:
    """Number of leading rows that make up the fit window.

    Same rule the search uses: ``None`` -> all rows, a float < 1 -> that fraction, otherwise an
    absolute row count (clipped to ``n``).  Keeping ONE definition guarantees that the search,
    the all-rows screen and the horizon models agree on where the evaluation period starts.
    """
    if fit_rows is None or not fit_rows:
        return int(n)
    return int(n * fit_rows) if fit_rows < 1 else min(int(fit_rows), int(n))


def informative_fraction_columns(values: np.ndarray) -> np.ndarray:
    """Per column: fraction of ALL rows that are finite and NOT equal to the column's modal value.

    ``np.isfinite(...).mean()`` is blind to a protected ratio that is exactly 0.0 on most rows
    (finite everywhere, informative almost nowhere).  This is the same metric as
    ``sim::informative_fraction`` in the Rust engine.
    """
    values = np.asarray(values, dtype=np.float64)
    if values.ndim != 2:
        raise ValueError("values must be 2-D")
    n_rows = values.shape[0]
    out = np.zeros(values.shape[1], dtype=np.float64)
    for j in range(values.shape[1]):
        col = values[:, j]
        col = col[np.isfinite(col)] + 0.0          # -0.0 -> +0.0 so both zeros are one value
        if col.size == 0 or n_rows == 0:
            continue
        _, counts = np.unique(col, return_counts=True)
        out[j] = (col.size - counts.max()) / n_rows
    return out


def infer_purge_rows(return_targets: pd.DataFrame) -> int:
    """Longest forward-label span, in rows, read off the targets themselves.

    A forward return at row t is NaN exactly when its window runs past the end of the data, so the
    number of trailing NaNs in a ``future_return__*`` column is the number of rows that label
    looks ahead.  The maximum over columns is the purge needed between train and test: any train
    row within that many rows of the boundary has a label that overlaps the test period.
    """
    purge = 0
    for column in return_targets.columns:
        isna = return_targets[column].isna().to_numpy()
        trailing = 0
        for flag in isna[::-1]:
            if not flag:
                break
            trailing += 1
        purge = max(purge, trailing)
    return int(purge)