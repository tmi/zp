"""Encoder-processor-decoder weather model (anemoi-inspired), in plain torch.

Constraints: this module must import and run under torch 2.14 (inference / export environment)
as well as the most recent torch (training environment). Keep it plain: nn.Linear, LayerNorm,
index_select / index_add message passing, F.scaled_dot_product_attention.

Input/output contract (identical for every architecture, so exported artifacts are drop-in):
    x:        (batch, n_input, npoints, n_vars) float32, physical units
    forcings: (batch, npoints, n_forcings)      float32
    returns:  (batch, npoints, n_vars)          float32, physical units, next 6h step
Normalisation and the residual connection run in float32; the trunk runs in the compute dtype
of the architecture (fp32 / bf16 / fp16), optionally with FP8 matmuls in the processor.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

import torch
import torch.nn.functional as F
from torch import nn

from cs13.capabilities import Capability, get_capability
from cs13.data import FORCINGS, NONNEGATIVE, VARIABLES, Stats
from cs13.graph import build_graphs

E4M3_MAX = 448.0


@dataclass(frozen=True)
class ModelConfig:
    nlat: int = 32
    nlon: int = 64
    mesh_nlat: int = 16
    mesh_nlon: int = 32
    variables: tuple[str, ...] = VARIABLES
    forcings: tuple[str, ...] = FORCINGS
    n_input: int = 2
    hidden: int = 128
    heads: int = 4
    layers: int = 4
    mlp_ratio: int = 2
    k_enc: int = 4
    k_dec: int = 3
    nonnegative: tuple[str, ...] = field(default=NONNEGATIVE)

    @property
    def npoints(self) -> int:
        return self.nlat * self.nlon

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ModelConfig:
        d = dict(d)
        for k in ("variables", "forcings", "nonnegative"):
            if k in d:
                d[k] = tuple(d[k])
        return cls(**d)


# --- FP8 linear (Hopper training) -----------------------------------------------------------


def _quantize_e4m3(t: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
    """Per-tensor scaled cast to float8_e4m3fn. Returns (fp8 tensor, float32 scale)."""
    amax = t.detach().abs().amax().float().clamp_min(1e-12)
    scale = amax / E4M3_MAX
    return (t.float() / scale).to(torch.float8_e4m3fn), scale


def fp8_linear(x: torch.Tensor, weight: torch.Tensor, bias: torch.Tensor | None) -> torch.Tensor:
    """y = x @ W^T + b with both operands in FP8 (e4m3), accumulation/output in bf16."""
    shape = x.shape
    x2 = x.reshape(-1, shape[-1]).contiguous()
    xq, sx = _quantize_e4m3(x2)
    wq, sw = _quantize_e4m3(weight)
    # _scaled_mm wants a row-major A and a column-major B: W is (out, in) row-major -> W^T is
    # (in, out) column-major, exactly what is needed.
    y = torch._scaled_mm(xq, wq.t(), scale_a=sx, scale_b=sw, out_dtype=torch.bfloat16)
    if bias is not None:
        y = y + bias.to(y.dtype)
    return y.reshape(*shape[:-1], weight.shape[0])


class _FP8LinearFn(torch.autograd.Function):
    """FP8 forward, bf16 backward (a simplified version of what torchao / TE do)."""

    @staticmethod
    def forward(
        ctx: Any, x: torch.Tensor, weight: torch.Tensor, bias: torch.Tensor | None
    ) -> torch.Tensor:
        ctx.save_for_backward(x, weight)
        ctx.has_bias = bias is not None
        return fp8_linear(x, weight, bias)

    @staticmethod
    def backward(ctx: Any, *grad_outputs: Any) -> Any:
        (grad,) = grad_outputs
        x, weight = ctx.saved_tensors
        g2 = grad.reshape(-1, grad.shape[-1]).to(torch.bfloat16)
        x2 = x.reshape(-1, x.shape[-1]).to(torch.bfloat16)
        grad_x = (g2 @ weight.to(torch.bfloat16)).reshape(x.shape).to(x.dtype)
        grad_w = (g2.t() @ x2).to(weight.dtype)
        grad_b = g2.sum(0).to(weight.dtype) if ctx.has_bias else None
        return grad_x, grad_w, grad_b


class FP8Linear(nn.Linear):
    """Drop-in nn.Linear whose matmul runs in FP8 (requires sm_89+ on CUDA; works on CPU).

    Parameters are kept in high precision ("master weights"); quantisation happens on the fly,
    so the state dict is identical to nn.Linear and the export fix is a plain module swap.
    """

    def forward(self, input: torch.Tensor) -> torch.Tensor:
        if torch.is_grad_enabled() and self.weight.requires_grad:
            return _FP8LinearFn.apply(input, self.weight, self.bias)
        return fp8_linear(input, self.weight, self.bias)


def make_linear(n_in: int, n_out: int, fp8: bool) -> nn.Linear:
    return FP8Linear(n_in, n_out) if fp8 else nn.Linear(n_in, n_out)


# --- building blocks ------------------------------------------------------------------------


class MLP(nn.Module):
    def __init__(self, n_in: int, n_hidden: int, n_out: int, fp8: bool = False) -> None:
        super().__init__()
        self.fc1 = make_linear(n_in, n_hidden, fp8)
        self.fc2 = make_linear(n_hidden, n_out, fp8)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.fc2(F.gelu(self.fc1(x)))


class GraphMapper(nn.Module):
    """One round of message passing on a bipartite graph src -> dst (encoder / decoder)."""

    src: torch.Tensor
    dst: torch.Tensor
    attr: torch.Tensor
    inv_deg: torch.Tensor

    def __init__(
        self, hidden: int, edges: torch.Tensor, attr: torch.Tensor, inv_deg: torch.Tensor
    ) -> None:
        super().__init__()
        self.register_buffer("src", edges[0].clone(), persistent=False)
        self.register_buffer("dst", edges[1].clone(), persistent=False)
        self.register_buffer("attr", attr, persistent=False)
        self.register_buffer("inv_deg", inv_deg[:, None], persistent=False)
        self.n_dst = int(inv_deg.shape[0])
        self.norm_src = nn.LayerNorm(hidden)
        self.norm_dst = nn.LayerNorm(hidden)
        self.edge_embed = nn.Linear(attr.shape[1], hidden)
        self.message = MLP(3 * hidden, hidden, hidden)
        self.update = MLP(2 * hidden, hidden, hidden)

    def forward(self, h_src: torch.Tensor, h_dst: torch.Tensor) -> torch.Tensor:
        b = h_src.shape[0]
        s = self.norm_src(h_src).index_select(1, self.src)
        d = self.norm_dst(h_dst).index_select(1, self.dst)
        e = self.edge_embed(self.attr).unsqueeze(0).expand(b, -1, -1)
        m = self.message(torch.cat([s, d, e.to(s.dtype)], dim=-1))
        agg = m.new_zeros(b, self.n_dst, m.shape[-1]).index_add(1, self.dst, m)
        agg = agg * self.inv_deg.to(agg.dtype)
        return h_dst + self.update(torch.cat([self.norm_dst(h_dst).to(agg.dtype), agg], dim=-1))


class SelfAttention(nn.Module):
    def __init__(self, hidden: int, heads: int, fp8: bool) -> None:
        super().__init__()
        self.heads = heads
        self.qkv = make_linear(hidden, 3 * hidden, fp8)
        self.proj = make_linear(hidden, hidden, fp8)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        b, n, h = x.shape
        qkv = self.qkv(x).view(b, n, 3, self.heads, h // self.heads).permute(2, 0, 3, 1, 4)
        q, k, v = qkv.unbind(0)
        # Generic SDPA: the kernel (flash / mem-efficient / cuDNN / math) is chosen at runtime
        # via torch.nn.attention.sdpa_kernel -- see capabilities.attention_backend.
        o = F.scaled_dot_product_attention(q, k, v)
        return self.proj(o.transpose(1, 2).reshape(b, n, h))


class TransformerBlock(nn.Module):
    def __init__(self, hidden: int, heads: int, mlp_ratio: int, fp8: bool) -> None:
        super().__init__()
        self.norm1 = nn.LayerNorm(hidden)
        self.attn = SelfAttention(hidden, heads, fp8)
        self.norm2 = nn.LayerNorm(hidden)
        self.mlp = MLP(hidden, mlp_ratio * hidden, hidden, fp8)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        x = x + self.attn(self.norm1(x)).to(x.dtype)
        return x + self.mlp(self.norm2(x)).to(x.dtype)


# --- the model ------------------------------------------------------------------------------


class Trunk(nn.Module):
    """Everything that runs in the compute dtype: embeddings, encoder, processor, decoder, head."""

    mesh_xyz: torch.Tensor

    def __init__(self, cfg: ModelConfig, fp8: bool) -> None:
        super().__init__()
        nv = len(cfg.variables)
        h = cfg.hidden
        g = build_graphs(cfg.nlat, cfg.nlon, cfg.mesh_nlat, cfg.mesh_nlon, cfg.k_enc, cfg.k_dec)
        t = {k: torch.from_numpy(v) for k, v in g.items()}
        self.register_buffer("mesh_xyz", t["mesh_xyz"], persistent=False)
        # first / last layers stay in high precision even with FP8 (common FP8 recipe)
        self.grid_embed = nn.Linear(cfg.n_input * nv + len(cfg.forcings), h)
        self.mesh_embed = nn.Linear(3, h)
        self.encoder = GraphMapper(h, t["enc_edges"], t["enc_attr"], t["enc_inv_deg"])
        self.processor = nn.ModuleList(
            [TransformerBlock(h, cfg.heads, cfg.mlp_ratio, fp8) for _ in range(cfg.layers)]
        )
        self.decoder = GraphMapper(h, t["dec_edges"], t["dec_attr"], t["dec_inv_deg"])
        self.head_norm = nn.LayerNorm(h)
        self.head = nn.Linear(h, nv)
        nn.init.normal_(self.head.weight, std=1e-3)  # start close to persistence
        nn.init.zeros_(self.head.bias)

    def forward(self, inp: torch.Tensor) -> torch.Tensor:
        b = inp.shape[0]
        h_grid = self.grid_embed(inp)
        h_mesh = self.mesh_embed(self.mesh_xyz).unsqueeze(0).expand(b, -1, -1)
        h_mesh = self.encoder(h_grid, h_mesh)
        for block in self.processor:
            h_mesh = block(h_mesh)
        h_grid = self.decoder(h_mesh, h_grid)
        return self.head(self.head_norm(h_grid))


class WeatherModel(nn.Module):
    mean: torch.Tensor
    std: torch.Tensor
    tendency_std: torch.Tensor
    nonneg_mask: torch.Tensor

    def __init__(self, cfg: ModelConfig, fp8: bool = False) -> None:
        super().__init__()
        self.cfg = cfg
        nv = len(cfg.variables)
        # normalisation statistics: persistent, float32, kept out of the trunk dtype cast
        self.register_buffer("mean", torch.zeros(nv))
        self.register_buffer("std", torch.ones(nv))
        self.register_buffer("tendency_std", torch.ones(nv))
        mask = torch.tensor([v in cfg.nonnegative for v in cfg.variables])
        self.register_buffer("nonneg_mask", mask, persistent=False)
        self.trunk = Trunk(cfg, fp8)

    def set_stats(self, stats: Stats) -> None:
        self.mean.copy_(torch.from_numpy(stats.mean))
        self.std.copy_(torch.from_numpy(stats.std))
        self.tendency_std.copy_(torch.from_numpy(stats.tendency_std))

    def set_compute_dtype(self, dtype: torch.dtype) -> WeatherModel:
        """Cast the trunk (weights + graph buffers); statistics stay float32."""
        self.trunk.to(dtype)
        return self

    @property
    def compute_dtype(self) -> torch.dtype:
        return self.trunk.grid_embed.weight.dtype

    def forward(self, x: torch.Tensor, forcings: torch.Tensor) -> torch.Tensor:
        b = x.shape[0]
        # float32: normalisation (raw msl ~1e5 Pa would overflow fp16!)
        xn = (x - self.mean) / self.std
        xn = xn.permute(0, 2, 1, 3).reshape(b, self.cfg.npoints, -1)
        inp = torch.cat([xn, forcings], dim=-1).to(self.compute_dtype)
        # compute dtype: trunk
        delta = self.trunk(inp).float()
        # float32: residual + constraints
        out = x[:, -1] + delta * self.tendency_std
        return torch.where(self.nonneg_mask, out.clamp_min(0.0), out)


# --- factory --------------------------------------------------------------------------------


def build_model(
    cfg: ModelConfig, arch: str | Capability, *, training: bool = False
) -> WeatherModel:
    """Model factory: architecture/capability -> model variant.

    The parameters (state dict) are identical across architectures; what changes is
    * FP8 matmuls in the processor (Hopper),
    * the trunk compute dtype at inference (fp32 CPU, bf16 Ampere+/Hopper/Blackwell, fp16 Volta).
      During training the weights stay fp32 and the compute dtype is applied via autocast.
    The attention kernel is not part of the model -- it's selected at runtime.
    """
    cap = get_capability(arch) if isinstance(arch, str) else arch
    model = WeatherModel(cfg, fp8=cap.fp8)
    if training:
        model.train()
    else:
        model.set_compute_dtype(cap.compute_dtype).eval()
    return model


def count_parameters(model: nn.Module) -> int:
    return sum(p.numel() for p in model.parameters())
