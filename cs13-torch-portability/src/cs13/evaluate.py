"""Evaluation helpers shared by training (eager model) and inference (exported model)."""

from __future__ import annotations

from collections.abc import Callable

import numpy as np

from cs13.data import VARIABLES, Trajectory

Predictor = Callable[[np.ndarray, np.ndarray], np.ndarray]


def lat_weights(nlat: int, nlon: int) -> np.ndarray:
    """cos(lat) area weights for the flattened grid, normalised to mean 1. Shape (npoints,)."""
    d = 180.0 / nlat
    lat = np.deg2rad(np.linspace(-90 + d / 2, 90 - d / 2, nlat))
    w = np.repeat(np.cos(lat), nlon)
    return (w / w.mean()).astype(np.float32)


def weighted_rmse(pred: np.ndarray, truth: np.ndarray, w: np.ndarray) -> np.ndarray:
    """pred/truth (..., npoints, n_vars) -> per-variable RMSE (n_vars,)."""
    se = (pred - truth) ** 2 * w[:, None]
    return np.sqrt(se.reshape(-1, se.shape[-2], se.shape[-1]).mean(axis=(0, 1)))


def rollout(
    predict: Predictor, traj: Trajectory, t0: np.ndarray, n_lead: int, n_input: int = 2
) -> np.ndarray:
    """Autoregressive forecasts from initial times t0 -> (len(t0), n_lead, npoints, n_vars)."""
    x = traj.states[t0[:, None] + np.arange(-n_input + 1, 1)[None, :]]  # (B, n_input, N, V)
    out = []
    for lead in range(1, n_lead + 1):
        y = predict(x, traj.forcings(t0 + lead))
        out.append(y)
        x = np.concatenate([x[:, 1:], y[:, None]], axis=1)
    return np.stack(out, axis=1)


def evaluate(
    predict: Predictor,
    traj: Trajectory,
    n_lead: int = 4,
    n_init: int = 16,
    n_input: int = 2,
    batch_size: int = 8,
) -> dict[str, dict[str, list[float]]]:
    """Lat-weighted RMSE per variable and lead time, model vs persistence."""
    nlat, nlon = traj.gen.grid.nlat, traj.gen.grid.nlon
    w = lat_weights(nlat, nlon)
    t0 = np.linspace(n_input - 1, len(traj) - n_lead - 1, n_init).astype(int)
    preds = np.concatenate(
        [
            rollout(predict, traj, t0[i : i + batch_size], n_lead, n_input)
            for i in range(0, len(t0), batch_size)
        ]
    )
    result: dict[str, dict[str, list[float]]] = {
        v: {"model": [], "persistence": []} for v in VARIABLES
    }
    for lead in range(1, n_lead + 1):
        truth = traj.states[t0 + lead]
        persistence = traj.states[t0]
        r_model = weighted_rmse(preds[:, lead - 1], truth, w)
        r_pers = weighted_rmse(persistence, truth, w)
        for i, v in enumerate(VARIABLES):
            result[v]["model"].append(float(r_model[i]))
            result[v]["persistence"].append(float(r_pers[i]))
    return result


def skill(result: dict[str, dict[str, list[float]]]) -> float:
    """Mean over variables and leads of 1 - RMSE_model / RMSE_persistence (>0 beats persistence)."""
    s = [
        1 - m / p
        for r in result.values()
        for m, p in zip(r["model"], r["persistence"], strict=True)
        if p > 0
    ]
    return float(np.mean(s))


def format_table(result: dict[str, dict[str, list[float]]]) -> str:
    n_lead = len(next(iter(result.values()))["model"])
    head = f"{'variable':<8} " + " ".join(
        f"{f'+{6 * (i + 1)}h model/pers':>24}" for i in range(n_lead)
    )
    lines = [head]
    for v, r in result.items():
        cells = [
            f"{m:>11.4g}/{p:<11.4g}" for m, p in zip(r["model"], r["persistence"], strict=True)
        ]
        lines.append(f"{v:<8} " + " ".join(f"{c:>24}" for c in cells))
    lines.append(f"skill vs persistence (mean 1 - rmse ratio): {skill(result):+.3f}")
    return "\n".join(lines)
