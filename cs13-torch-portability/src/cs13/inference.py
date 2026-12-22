"""Inference pipeline: exported artifact + torch 2.14, autoregressive rollout on fresh data.

    python -m cs13.inference --arch volta exported/hopper-to-volta --out forecasts/volta

Only needs torch + numpy/xarray; no training code is imported.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import numpy as np
import torch

from cs13.capabilities import get_capability
from cs13.data import SyntheticWeather, Trajectory, from_array
from cs13.evaluate import evaluate, format_table, rollout, skill
from cs13.io import grid_config, load_meta
from cs13.runtime import load_exported, make_predictor

logger = logging.getLogger("cs13.inference")

INFERENCE_SEED = 2


def run(args: argparse.Namespace) -> int:
    cap = get_capability(args.arch)
    exported = Path(args.exported)
    meta = load_meta(exported if exported.is_dir() else exported.parent)
    grid = grid_config(meta)
    n_input = int(meta["model"]["n_input"])

    ep, device = load_exported(exported, cap, args.device)
    module = ep.module()
    predict = make_predictor(module, cap, device)
    logger.info(
        "torch %s, arch %s on %s, attention backends %s",
        torch.__version__,
        cap.name,
        device,
        [b.name for b in cap.infer_attention],
    )

    # fresh data: different seed and season than training / validation
    t = time.time()
    traj = Trajectory(
        SyntheticWeather(grid), INFERENCE_SEED, args.length, start_step=args.start_step
    )
    logger.info(
        "generated %d steps of initial conditions/truth in %.1fs", args.length, time.time() - t
    )

    t = time.time()
    result = evaluate(predict, traj, n_lead=args.n_lead, n_init=args.n_init, n_input=n_input)
    elapsed = time.time() - t
    s = skill(result)
    logger.info(
        "%d forecasts x %d steps in %.1fs; lat-weighted RMSE:\n%s",
        args.n_init,
        args.n_lead,
        elapsed,
        format_table(result),
    )

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    t0 = np.array([n_input - 1])
    fc = rollout(predict, traj, t0, args.n_lead, n_input)[0]
    times = traj.times[t0[0] + 1 : t0[0] + 1 + args.n_lead]
    ds = from_array(fc, times, grid)
    ds.attrs.update(arch=cap.name, torch=torch.__version__, init_time=str(traj.times[t0[0]]))
    ds.to_netcdf(out / "forecast.nc")
    (out / "metrics.json").write_text(
        json.dumps(
            {
                "arch": cap.name,
                "torch": torch.__version__,
                "device": device,
                "skill": s,
                "rmse": result,
            },
            indent=2,
        )
    )
    logger.info("skill vs persistence %+.3f; wrote %s", s, out)
    if args.min_skill is not None and s < args.min_skill:
        logger.error("skill %.3f below required %.3f", s, args.min_skill)
        return 1
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--arch", required=True)
    p.add_argument("--device", default=None)
    p.add_argument("--out", default=None, help="output dir (default: <exported>/inference-<arch>)")
    p.add_argument(
        "--length", type=int, default=120, help="length of the generated truth (6h steps)"
    )
    p.add_argument(
        "--start-step",
        type=int,
        default=600,
        help="start of the truth, in 6h steps from 2020-01-01",
    )
    p.add_argument("--n-lead", type=int, default=8)
    p.add_argument("--n-init", type=int, default=16)
    p.add_argument(
        "--min-skill", type=float, default=None, help="fail if skill vs persistence is lower"
    )
    p.add_argument("exported")
    args = p.parse_args(argv)
    if args.out is None:
        base = Path(args.exported)
        args.out = str((base if base.is_dir() else base.parent) / f"inference-{args.arch}")
    return args


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    sys.exit(run(parse_args(argv)))


if __name__ == "__main__":
    main()
