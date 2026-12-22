"""Training pipeline (most recent torch; Hopper features when available).

python -m cs13.train --arch {cpu,rtx,hopper} --out runs/<arch>
"""

from __future__ import annotations

import argparse
import logging
import math
import time
from pathlib import Path
from typing import Any

import numpy as np
import torch

from cs13.capabilities import attention_backend, check_device, get_capability
from cs13.data import GridConfig, Stats, SyntheticWeather, Trajectory
from cs13.evaluate import evaluate, format_table, lat_weights, skill
from cs13.io import save_checkpoint
from cs13.model import ModelConfig, WeatherModel, build_model, count_parameters

logger = logging.getLogger("cs13.train")

DEFAULTS: dict[str, dict[str, int]] = {
    # quick enough for a CPU end-to-end run (a few minutes)
    "cpu": {"steps": 500, "batch_size": 4, "train_len": 1200},
    "gpu": {"steps": 4000, "batch_size": 16, "train_len": 4000},
}
TRAIN_SEED = 0
VAL_SEED = 1


def make_predictor(
    model: WeatherModel, device: str, autocast_dtype: torch.dtype | None, backends: Any
) -> Any:
    def predict(x: np.ndarray, f: np.ndarray) -> np.ndarray:
        xt = torch.from_numpy(x).to(device)
        ft = torch.from_numpy(f).to(device)
        with (
            torch.no_grad(),
            attention_backend(backends),
            torch.autocast(
                device, dtype=autocast_dtype or torch.float32, enabled=autocast_dtype is not None
            ),
        ):
            return model(xt, ft).float().cpu().numpy()

    return predict


def train(args: argparse.Namespace) -> dict[str, Any]:
    cap = get_capability(args.arch)
    if not cap.trainable:
        raise SystemExit(f"training on {cap.name} is not supported in this case study")
    device = args.device or cap.device
    check_device(cap, device)
    preset = DEFAULTS["cpu" if device == "cpu" else "gpu"]
    steps = args.steps or preset["steps"]
    batch_size = args.batch_size or preset["batch_size"]
    train_len = args.train_len or preset["train_len"]
    torch.manual_seed(args.seed)
    rng = np.random.default_rng(args.seed)

    cfg = ModelConfig()
    grid = GridConfig(cfg.nlat, cfg.nlon)
    gen = SyntheticWeather(grid)
    t = time.time()
    train_traj = Trajectory(gen, TRAIN_SEED, train_len)
    val_traj = Trajectory(gen, VAL_SEED, args.val_len, start_step=train_len)
    stats = Stats.compute(train_traj.states)
    logger.info(
        "generated data in %.1fs: train %d steps, val %d steps",
        time.time() - t,
        train_len,
        args.val_len,
    )

    model = build_model(cfg, cap, training=True)
    model.set_stats(stats)
    model.to(device)
    logger.info(
        "arch=%s device=%s params=%d fp8=%s compute_dtype=%s attention=%s",
        cap.name,
        device,
        count_parameters(model),
        cap.fp8,
        cap.compute_dtype,
        [b.name for b in cap.train_attention],
    )
    step_fn: Any = torch.compile(model) if args.compile else model

    autocast_dtype = None if cap.compute_dtype == torch.float32 else cap.compute_dtype
    opt = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    warmup = max(1, steps // 20)
    sched = torch.optim.lr_scheduler.LambdaLR(
        opt,
        lambda s: (
            min(1.0, (s + 1) / warmup) * 0.5 * (1 + math.cos(math.pi * min(s, steps) / steps))
        ),
    )
    w = torch.from_numpy(lat_weights(cfg.nlat, cfg.nlon)).to(device)[None, :, None]
    tend_std = model.tendency_std
    idx_pool = train_traj.valid_indices(cfg.n_input)

    t = time.time()
    history: list[float] = []
    with attention_backend(cap.train_attention, cap.train_flash_impl if device != "cpu" else None):
        for step in range(1, steps + 1):
            idx = rng.choice(idx_pool, size=batch_size, replace=False)
            x, f, y = (torch.from_numpy(a).to(device) for a in train_traj.sample(idx, cfg.n_input))
            with torch.autocast(
                device, dtype=autocast_dtype or torch.float32, enabled=autocast_dtype is not None
            ):
                pred = step_fn(x, f)
            loss = (((pred.float() - y) / tend_std) ** 2 * w).mean()
            opt.zero_grad(set_to_none=True)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
            sched.step()
            history.append(loss.item())
            if step % args.log_every == 0 or step == steps:
                logger.info(
                    "step %5d/%d loss %.4f lr %.2e (%.2fs/step)",
                    step,
                    steps,
                    float(np.mean(history[-args.log_every :])),
                    sched.get_last_lr()[0],
                    (time.time() - t) / step,
                )
    train_time = time.time() - t

    model.eval()
    predict = make_predictor(model, device, autocast_dtype, cap.infer_attention)
    result = evaluate(predict, val_traj, n_lead=args.n_lead)
    logger.info("validation (lat-weighted RMSE):\n%s", format_table(result))

    meta: dict[str, Any] = {
        "arch": cap.name,
        "model": cfg.to_dict(),
        "torch": torch.__version__,
        "device": device,
        "device_name": torch.cuda.get_device_name() if device == "cuda" else "cpu",
        "train": {
            "steps": steps,
            "batch_size": batch_size,
            "train_len": train_len,
            "lr": args.lr,
            "seed": args.seed,
            "compile": args.compile,
            "fp8": cap.fp8,
            "autocast_dtype": str(autocast_dtype),
            "attention": [b.name for b in cap.train_attention],
            "flash_impl": cap.train_flash_impl,
            "final_loss": float(np.mean(history[-args.log_every :])),
            "seconds": train_time,
        },
        "validation": {"skill": skill(result), "rmse": result},
    }
    save_checkpoint(model, Path(args.out), meta)
    logger.info("saved checkpoint to %s", args.out)
    return meta


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--arch", required=True)
    p.add_argument("--out", required=True)
    p.add_argument(
        "--device", default=None, help="override device (e.g. cpu to simulate a GPU arch)"
    )
    p.add_argument("--steps", type=int, default=None)
    p.add_argument("--batch-size", type=int, default=None)
    p.add_argument(
        "--train-len", type=int, default=None, help="training trajectory length (6h steps)"
    )
    p.add_argument("--val-len", type=int, default=200)
    p.add_argument("--n-lead", type=int, default=4)
    p.add_argument("--lr", type=float, default=1e-3)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--compile", action="store_true", help="torch.compile the training model")
    p.add_argument("--log-every", type=int, default=50)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    train(parse_args(argv))


if __name__ == "__main__":
    main()
