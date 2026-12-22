"""Loading exported artifacts on the target machine (torch 2.14)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import numpy as np
import torch
from safetensors.torch import load_file

from cs13.capabilities import Capability, attention_backend, check_device

logger = logging.getLogger(__name__)

PT2 = "model.pt2"
SAMPLE = "sample.safetensors"


def resolve_pt2(path: Path) -> Path:
    pt2 = path / PT2 if path.is_dir() else path
    if not pt2.exists():
        raise FileNotFoundError(pt2)
    return pt2


def load_exported(path: Path, cap: Capability, device: str | None = None) -> tuple[Any, str]:
    """Load a .pt2 and move it to the architecture's device. Returns (callable module, device)."""
    device = device or cap.device
    check_device(cap, device)
    ep = torch.export.load(str(resolve_pt2(path)))
    if device != "cpu":
        from torch.export.passes import move_to_device_pass

        ep = move_to_device_pass(ep, device)
    return ep, device


def load_sample(path: Path) -> dict[str, torch.Tensor]:
    return load_file(str(resolve_pt2(path).parent / SAMPLE))


def make_predictor(module: Any, cap: Capability, device: str) -> Any:
    """numpy -> numpy predictor running the exported module with the target's SDPA backends."""

    def predict(x: np.ndarray, f: np.ndarray) -> np.ndarray:
        with torch.no_grad(), attention_backend(cap.infer_attention):
            y = module(torch.from_numpy(x).to(device), torch.from_numpy(f).to(device))
        return y.float().cpu().numpy()

    return predict
