from __future__ import annotations

import numpy as np

from cs13.data import FORCINGS, VARIABLES, GridConfig, Stats, SyntheticWeather, Trajectory, to_array


def test_deterministic_and_shapes() -> None:
    gen = SyntheticWeather()
    a = to_array(gen.trajectory(seed=3, n_steps=10))
    b = to_array(gen.trajectory(seed=3, n_steps=10))
    c = to_array(gen.trajectory(seed=4, n_steps=10))
    assert a.shape == (10, GridConfig().npoints, len(VARIABLES))
    np.testing.assert_array_equal(a, b)
    assert not np.allclose(a, c)
    assert np.isfinite(a).all()


def test_physical_ranges() -> None:
    ds = SyntheticWeather().trajectory(seed=0, n_steps=40)
    assert 200 < float(ds.t2m.min()) and float(ds.t2m.max()) < 330
    assert 95_000 < float(ds.msl.min()) and float(ds.msl.max()) < 108_000
    assert float(ds.tp.min()) >= 0 and float(ds.q.min()) >= 0
    assert 45_000 < float(ds.z500.mean()) < 60_000
    assert (np.diff(ds.time.values) == np.timedelta64(6, "h")).all()


def test_signal_is_present() -> None:
    """Consecutive steps are correlated (persistence beats a random other step)."""
    s = Trajectory(SyntheticWeather(), seed=0, n_steps=60).states
    anomalies = s - s.mean(axis=0)
    pers = np.sqrt(((anomalies[1:] - anomalies[:-1]) ** 2).mean(axis=(0, 1)))
    shuffled = np.sqrt(((anomalies[30:] - anomalies[:30]) ** 2).mean(axis=(0, 1)))
    msl, z500 = VARIABLES.index("msl"), VARIABLES.index("z500")
    assert pers[msl] < 0.5 * shuffled[msl]
    assert pers[z500] < 0.5 * shuffled[z500]


def test_samples_and_stats() -> None:
    traj = Trajectory(SyntheticWeather(), seed=0, n_steps=12)
    idx = traj.valid_indices()
    x, f, y = traj.sample(idx[:3])
    assert x.shape == (3, 2, traj.states.shape[1], len(VARIABLES))
    assert f.shape == (3, traj.states.shape[1], len(FORCINGS))
    np.testing.assert_array_equal(x[:, -1], traj.states[idx[:3]])
    np.testing.assert_array_equal(y, traj.states[idx[:3] + 1])
    stats = Stats.compute(traj.states)
    assert (stats.std > 0).all() and (stats.tendency_std > 0).all()
