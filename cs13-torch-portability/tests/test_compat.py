from __future__ import annotations

import pytest
import torch
import torch.nn.functional as F
from torch import nn

from cs13.capabilities import get_capability
from cs13.compat import has_errors, inspect_program, op_inventory
from cs13.data import Stats, SyntheticWeather, Trajectory
from cs13.export import apply_fixes, count_fp8, example_inputs, export_model
from cs13.model import ModelConfig, WeatherModel, build_model


def _rules(findings: list) -> dict[str, str]:
    return {f.rule: f.severity for f in findings}


def _source_model(cfg: ModelConfig, arch: str) -> WeatherModel:
    """A model as if trained on `arch` (with realistic normalisation statistics)."""
    cap = get_capability(arch)
    model = WeatherModel(cfg, fp8=cap.fp8)
    model.set_stats(Stats.compute(Trajectory(SyntheticWeather(), seed=0, n_steps=20).states))
    return model.set_compute_dtype(cap.compute_dtype).eval()


def test_op_inventory_present() -> None:
    inv = op_inventory("2.14")
    assert inv is not None and "aten::scaled_dot_product_attention" in inv


def test_cpu_export_is_clean(tiny_cfg: ModelConfig) -> None:
    model = build_model(tiny_cfg, "cpu")
    ep = export_model(model, *example_inputs(tiny_cfg))
    findings = inspect_program(ep, get_capability("cpu"))
    assert not has_errors(findings)
    assert _rules(findings)["attention-generic"] == "info"


def test_hopper_to_volta_needs_fixes(tiny_cfg: ModelConfig) -> None:
    x, f = example_inputs(tiny_cfg)
    volta = get_capability("volta")
    unfixed = inspect_program(export_model(_source_model(tiny_cfg, "hopper"), x, f), volta)
    rules = _rules(unfixed)
    assert rules["fp8"] == "error" and rules["bf16"] == "error"

    model = _source_model(tiny_cfg, "hopper")
    fixes = apply_fixes(model, get_capability("hopper"), volta)
    assert count_fp8(model) == 0 and model.compute_dtype == torch.float16
    assert any(s.startswith("fp8") for s in fixes) and any(s.startswith("dtype") for s in fixes)
    ep = export_model(model, x, f)
    assert not has_errors(inspect_program(ep, volta))
    # fixed artifact == the factory's volta variant
    expected = build_model(tiny_cfg, "volta")
    expected.load_state_dict(model.state_dict())
    with torch.no_grad():
        y = ep.module()(x, f)
        assert torch.isfinite(y).all()
        torch.testing.assert_close(y, expected(x, f))


def test_hopper_to_blackwell_keeps_bf16(tiny_cfg: ModelConfig) -> None:
    model = _source_model(tiny_cfg, "hopper")
    apply_fixes(model, get_capability("hopper"), get_capability("blackwell"))
    assert count_fp8(model) == 0 and model.compute_dtype == torch.bfloat16


class _BakedAttention(nn.Module):
    def forward(self, q: torch.Tensor) -> torch.Tensor:
        return torch.ops.aten._scaled_dot_product_flash_attention_for_cpu(q, q, q)[0]


class _Autocast(nn.Module):
    def __init__(self) -> None:
        super().__init__()
        self.lin = nn.Linear(8, 8)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        with torch.autocast("cpu", dtype=torch.bfloat16):
            return F.relu(self.lin(x))


@pytest.mark.parametrize(
    ("module", "inputs", "rule"),
    [
        (_BakedAttention(), (torch.randn(1, 2, 16, 8),), "attention-backend-baked"),
        (_Autocast(), (torch.randn(4, 8),), "bf16"),
    ],
)
def test_checker_flags_hazards(
    module: nn.Module, inputs: tuple[torch.Tensor, ...], rule: str
) -> None:
    with torch.no_grad():
        ep = torch.export.export(module, inputs)
    findings = inspect_program(ep, get_capability("volta"))
    assert _rules(findings).get(rule) == "error", findings
