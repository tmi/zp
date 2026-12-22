"""Import an exported artifact on the target machine and verify it (`just import <arch> <dir>`).

    python -m cs13.verify --arch volta exported/hopper-to-volta

Checks: the .pt2 deserialises with this torch, the graph passes the compatibility rules for the
target, it runs on the target device with the target's attention backends, and the outputs
match the fp32 reference recorded at export time.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import torch

from cs13.capabilities import attention_backend, detect_capability, get_capability
from cs13.compat import findings_to_json, format_findings, has_errors, inspect_program
from cs13.export import TOLERANCE, tendency_error
from cs13.runtime import load_exported, load_sample

logger = logging.getLogger("cs13.verify")


def sdpa_report(device: str, dtype: torch.dtype) -> dict[str, bool]:
    """Which fused SDPA kernels could run for a typical processor call on this device."""
    if device != "cuda":
        return {}
    from torch.backends.cuda import can_use_efficient_attention, can_use_flash_attention
    from torch.nn.attention import SDPAParams

    q = torch.randn(1, 4, 512, 32, device=device, dtype=dtype)
    params = SDPAParams(q, q, q, None, 0.0, False, False)
    return {
        "flash": bool(can_use_flash_attention(params, False)),
        "efficient": bool(can_use_efficient_attention(params, False)),
    }


def verify(args: argparse.Namespace) -> int:
    cap = get_capability(args.arch)
    logger.info(
        "torch %s, detected machine: %s, target arch: %s",
        torch.__version__,
        detect_capability(),
        cap.name,
    )
    t = time.time()
    ep, device = load_exported(Path(args.exported), cap, args.device)
    logger.info("loaded %s in %.2fs, device %s", args.exported, time.time() - t, device)

    findings = inspect_program(ep, cap)
    logger.info("compatibility report:\n%s", format_findings(findings))

    sample = load_sample(Path(args.exported))
    x, f = sample["x"].to(device), sample["forcings"].to(device)
    ref = sample["reference"].to(device)
    module = ep.module()
    with torch.no_grad(), attention_backend(cap.infer_attention):
        y = module(x, f)  # warm-up + correctness
        if device == "cuda":
            torch.cuda.synchronize()
        t = time.time()
        for _ in range(args.repeats):
            module(x, f)
        if device == "cuda":
            torch.cuda.synchronize()
        dt = (time.time() - t) / args.repeats

    err = tendency_error(y, ref, ep.state_dict["tendency_std"].to(device))
    dtype = ep.state_dict["trunk.grid_embed.weight"].dtype
    tol = TOLERANCE.get(dtype, TOLERANCE[torch.float32])
    report = {
        "arch": cap.name,
        "torch": torch.__version__,
        "device": device,
        "device_name": torch.cuda.get_device_name() if device == "cuda" else "cpu",
        "attention_backends": [b.name for b in cap.infer_attention],
        "sdpa_kernels_available": sdpa_report(device, dtype),
        "error_vs_reference": err,
        "tolerance": tol,
        "latency_ms_batch2": dt * 1e3,
        "compat": findings_to_json(findings),
    }
    logger.info(
        "error vs fp32 reference: %.2e (tolerance %.0e); latency %.1f ms / batch of %d; "
        "sdpa kernels: %s",
        err,
        tol,
        dt * 1e3,
        x.shape[0],
        report["sdpa_kernels_available"],
    )
    out = Path(args.exported)
    out = out if out.is_dir() else out.parent
    (out / f"verify-{cap.name}.json").write_text(json.dumps(report, indent=2))
    ok = not has_errors(findings) and err <= tol
    logger.info("import check %s", "PASSED" if ok else "FAILED")
    return 0 if ok else 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--arch", required=True)
    p.add_argument("--device", default=None)
    p.add_argument("--repeats", type=int, default=10)
    p.add_argument("exported", help="export directory (or model.pt2 inside it)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    sys.exit(verify(parse_args(argv)))


if __name__ == "__main__":
    main()
