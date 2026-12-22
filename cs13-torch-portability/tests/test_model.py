from __future__ import annotations

import pytest
import torch

from cs13.capabilities import CAPABILITIES
from cs13.model import FP8Linear, ModelConfig, build_model, fp8_linear


def _inputs(cfg: ModelConfig, b: int = 2) -> tuple[torch.Tensor, torch.Tensor]:
    x = torch.randn(b, cfg.n_input, cfg.npoints, len(cfg.variables))
    return x, torch.randn(b, cfg.npoints, len(cfg.forcings))


@pytest.mark.parametrize("arch", list(CAPABILITIES))
def test_factory_variants(arch: str, tiny_cfg: ModelConfig) -> None:
    cap = CAPABILITIES[arch]
    model = build_model(tiny_cfg, arch)
    assert model.compute_dtype == cap.compute_dtype
    assert model.mean.dtype == torch.float32  # statistics never cast
    assert any(isinstance(m, FP8Linear) for m in model.modules()) == cap.fp8
    x, f = _inputs(tiny_cfg)
    with torch.no_grad():
        y = model(x, f)
    assert y.shape == x[:, -1].shape and y.dtype == torch.float32
    assert torch.isfinite(y).all()


def test_state_dicts_identical_across_archs(tiny_cfg: ModelConfig) -> None:
    keys = {arch: set(build_model(tiny_cfg, arch).state_dict()) for arch in CAPABILITIES}
    assert len({frozenset(k) for k in keys.values()}) == 1


def test_starts_near_persistence_and_nonnegative(tiny_cfg: ModelConfig) -> None:
    model = build_model(tiny_cfg, "cpu")
    x, f = _inputs(tiny_cfg)
    with torch.no_grad():
        y = model(x, f)
    signed = [i for i, v in enumerate(tiny_cfg.variables) if v not in tiny_cfg.nonnegative]
    assert (y - x[:, -1])[..., signed].abs().max() < 0.1
    for v in tiny_cfg.nonnegative:
        assert (y[..., tiny_cfg.variables.index(v)] >= 0).all()


def test_fp8_linear_matches_and_trains() -> None:
    x = torch.randn(64, 32, requires_grad=True)
    lin = FP8Linear(32, 48)
    ref = torch.nn.functional.linear(x, lin.weight, lin.bias)
    y = lin(x)
    assert y.dtype == torch.bfloat16
    assert ((y.float() - ref).norm() / ref.norm()) < 0.1  # e4m3 has ~2 significant digits
    y.float().square().mean().backward()
    assert lin.weight.grad is not None and x.grad is not None
    with torch.no_grad():
        torch.testing.assert_close(lin(x), fp8_linear(x, lin.weight, lin.bias))


def test_training_reduces_loss(tiny_cfg: ModelConfig) -> None:
    model = build_model(tiny_cfg, "cpu", training=True)
    x, f = _inputs(tiny_cfg, b=4)
    target = x[:, -1] + 0.5
    opt = torch.optim.Adam(model.parameters(), lr=3e-3)
    losses = []
    for _ in range(30):
        loss = (model(x, f) - target).square().mean()
        opt.zero_grad()
        loss.backward()
        opt.step()
        losses.append(loss.item())
    assert losses[-1] < 0.5 * losses[0]
