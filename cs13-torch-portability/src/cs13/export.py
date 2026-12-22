"""Export a trained checkpoint for a target architecture: fix -> torch.export -> check -> save.

    python -m cs13.export --source-arch hopper --target-arch volta \
        --weights runs/hopper/model.safetensors --out exported/hopper-to-volta

Primary path: run this with torch 2.14 (the inference torch), so that the .pt2 is loadable on
the target by construction -- this is why the model code must stay torch-2.14 compatible.
Tracing happens on CPU; the artifact is moved to the GPU at load time.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import torch
from safetensors.torch import save_file
from torch import nn

from cs13.capabilities import Capability, attention_backend, get_capability
from cs13.compat import findings_to_json, format_findings, has_errors, inspect_program
from cs13.data import SyntheticWeather, Trajectory
from cs13.io import grid_config, load_meta, load_weights, model_config, save_checkpoint
from cs13.model import FP8Linear, ModelConfig, WeatherModel
from cs13.runtime import PT2, SAMPLE

logger = logging.getLogger("cs13.export")

EXPORT_SEED = 7
# Allowed error of the exported model vs. the fp32 eager reference, in units of the per-variable
# 6h tendency standard deviation (i.e. relative to a "typical" forecast increment).
TOLERANCE = {torch.float32: 1e-3, torch.bfloat16: 0.15, torch.float16: 0.05}


# --- fixes ----------------------------------------------------------------------------------


def swap_fp8_linears(model: nn.Module) -> int:
    """Replace FP8Linear with nn.Linear holding the (high precision) master weights."""
    n = 0
    for parent in model.modules():
        for name, child in list(parent.named_children()):
            if isinstance(child, FP8Linear):
                lin = nn.Linear(child.in_features, child.out_features, bias=child.bias is not None)
                lin.to(device=child.weight.device, dtype=child.weight.dtype)
                lin.load_state_dict(child.state_dict())
                setattr(parent, name, lin)
                n += 1
    return n


def count_fp8(model: nn.Module) -> int:
    return sum(isinstance(m, FP8Linear) for m in model.modules())


def apply_fixes(model: WeatherModel, source: Capability, target: Capability) -> list[str]:
    """Make a model built for `source` runnable on `target`. Returns a log of applied fixes."""
    fixes: list[str] = []
    if count_fp8(model) and not target.fp8:
        n = swap_fp8_linears(model)
        fixes.append(f"fp8: replaced {n} FP8Linear (torch._scaled_mm) with nn.Linear")
    if model.compute_dtype != target.compute_dtype:
        fixes.append(
            f"dtype: trunk {model.compute_dtype} -> {target.compute_dtype}"
            " (statistics/residual stay fp32)"
        )
        model.set_compute_dtype(target.compute_dtype)
    if source.train_attention != target.infer_attention:
        fixes.append(
            "attention: trained with "
            + "/".join(b.name for b in source.train_attention)
            + (f" (+{source.train_flash_impl} if installed)" if source.train_flash_impl else "")
            + ", inference uses "
            + "/".join(b.name for b in target.infer_attention)
            + " -- generic SDPA kept in the graph, backend chosen at runtime"
        )
    return fixes


# --- export ---------------------------------------------------------------------------------


def example_inputs(cfg: ModelConfig, batch: int = 2) -> tuple[torch.Tensor, torch.Tensor]:
    traj = Trajectory(
        SyntheticWeather(grid_config({"model": cfg.to_dict()})), EXPORT_SEED, batch + cfg.n_input
    )
    idx = np.arange(cfg.n_input - 1, cfg.n_input - 1 + batch)
    x, f, _ = traj.sample(idx, cfg.n_input)
    return torch.from_numpy(x), torch.from_numpy(f)


def export_model(
    model: nn.Module, x: torch.Tensor, f: torch.Tensor, decompose: bool = False
) -> torch.export.ExportedProgram:
    batch = torch.export.Dim("batch", min=1, max=1024)
    with torch.no_grad():
        ep = torch.export.export(model, (x, f), dynamic_shapes=({0: batch}, {0: batch}))
    if decompose:
        # Demonstrates a portability pitfall: lowering to core aten replaces the generic SDPA op
        # by whatever kernel/decomposition the *exporting* machine would pick.
        ep = ep.run_decompositions()
    return ep


def tendency_error(y: torch.Tensor, ref: torch.Tensor, tend_std: torch.Tensor) -> float:
    """RMS difference between two predictions, in units of the tendency std."""
    return float((((y.float() - ref.float()) / tend_std) ** 2).mean().sqrt())


def run_export(args: argparse.Namespace) -> int:
    source = get_capability(args.source_arch)
    target = get_capability(args.target_arch)
    meta = load_meta(Path(args.weights))
    if meta.get("arch") != source.name:
        logger.warning(
            "checkpoint was trained as %s, exporting as source %s", meta.get("arch"), source.name
        )
    cfg = model_config(meta)
    state = load_weights(Path(args.weights))

    # 1. rebuild the *source* architecture from the 2.14-compatible model code + safetensors
    model = WeatherModel(cfg, fp8=source.fp8)
    model.load_state_dict(state)
    model.set_compute_dtype(source.compute_dtype).eval()
    reference = WeatherModel(cfg, fp8=False)
    reference.load_state_dict(state)
    reference.eval()

    # 2. fix
    fixes = [] if args.no_fix else apply_fixes(model, source, target)
    for fx_ in fixes:
        logger.info("fix: %s", fx_)
    if args.no_fix:
        logger.warning("--no-fix: exporting the source architecture as-is")

    # 3. export (on CPU)
    x, f = example_inputs(cfg)
    t = time.time()
    ep = export_model(model, x, f, decompose=args.decompose)
    logger.info("torch.export done in %.1fs (torch %s)", time.time() - t, torch.__version__)

    # 4. check
    findings = inspect_program(ep, target)
    logger.info("compatibility report for %s:\n%s", target.name, format_findings(findings))

    # 5. numerical check vs fp32 eager reference (CPU)
    with torch.no_grad(), attention_backend((torch.nn.attention.SDPBackend.MATH,)):
        y_ref = reference(x, f)
        y_exp = ep.module()(x, f)
    err = tendency_error(y_exp, y_ref, reference.tendency_std)
    tol = TOLERANCE[target.compute_dtype]
    logger.info("exported vs fp32 eager: %.2e tendency-std units (tolerance %.0e)", err, tol)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    torch.export.save(ep, str(out / PT2))
    save_checkpoint(
        model,
        out,
        {
            **meta,
            "arch": target.name,
            "export": {
                "source_arch": source.name,
                "target_arch": target.name,
                "source_weights": str(args.weights),
                "torch": torch.__version__,
                "fixes": fixes,
                "no_fix": args.no_fix,
                "decompose": args.decompose,
                "numerical_error": err,
                "tolerance": tol,
                "compat": findings_to_json(findings),
            },
        },
    )
    save_file(
        {"x": x, "forcings": f, "expected": y_exp.contiguous(), "reference": y_ref.contiguous()},
        str(out / SAMPLE),
    )
    logger.info("saved %s", out)

    ok = True
    if has_errors(findings):
        logger.error("compatibility check FAILED for target %s", target.name)
        ok = False
    if err > tol:
        logger.error("numerical check FAILED: %.3g > %.3g", err, tol)
        ok = False
    return 0 if ok or args.allow_errors else 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--source-arch", required=True)
    p.add_argument("--target-arch", required=True)
    p.add_argument("--weights", required=True, help="checkpoint dir or model.safetensors")
    p.add_argument("--out", required=True)
    p.add_argument(
        "--no-fix", action="store_true", help="skip fixes (to see what the checker reports)"
    )
    p.add_argument(
        "--decompose", action="store_true", help="run_decompositions() after export (pitfall demo)"
    )
    p.add_argument("--allow-errors", action="store_true", help="exit 0 even if checks fail")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    sys.exit(run_export(parse_args(argv)))


def summary(out: Path) -> dict[str, Any]:
    return json.loads((out / "config.json").read_text())["export"]


if __name__ == "__main__":
    main()
