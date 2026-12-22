from __future__ import annotations

import pytest
import torch

from cs13.model import ModelConfig


@pytest.fixture(scope="session")
def tiny_cfg() -> ModelConfig:
    """Small model for fast tests (same grid as production so data/graphs are exercised)."""
    return ModelConfig(mesh_nlat=8, mesh_nlon=16, hidden=32, heads=2, layers=2)


@pytest.fixture(autouse=True)
def _seed() -> None:
    torch.manual_seed(0)
