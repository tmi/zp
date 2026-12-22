"""Checkpoint / artifact I/O: weights as safetensors, metadata as json."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import torch
from safetensors.torch import load_file, save_file
from torch import nn

from cs13.data import GridConfig
from cs13.model import ModelConfig

WEIGHTS = "model.safetensors"
CONFIG = "config.json"


def save_checkpoint(model: nn.Module, out: Path, meta: dict[str, Any]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    state = {k: v.detach().contiguous().cpu() for k, v in model.state_dict().items()}
    save_file(state, str(out / WEIGHTS), metadata={"arch": str(meta.get("arch", ""))})
    (out / CONFIG).write_text(json.dumps(meta, indent=2, default=str))


def resolve_checkpoint(path: Path) -> tuple[Path, Path]:
    """Accept either a checkpoint directory or the .safetensors file inside it."""
    weights = path / WEIGHTS if path.is_dir() else path
    config = weights.parent / CONFIG
    if not weights.exists() or not config.exists():
        raise FileNotFoundError(f"expected {weights} and {config}")
    return weights, config


def load_meta(path: Path) -> dict[str, Any]:
    _, config = resolve_checkpoint(path)
    return json.loads(config.read_text())


def load_weights(path: Path) -> dict[str, torch.Tensor]:
    weights, _ = resolve_checkpoint(path)
    return load_file(str(weights))


def model_config(meta: dict[str, Any]) -> ModelConfig:
    return ModelConfig.from_dict(meta["model"])


def grid_config(meta: dict[str, Any]) -> GridConfig:
    cfg = model_config(meta)
    return GridConfig(cfg.nlat, cfg.nlon)
