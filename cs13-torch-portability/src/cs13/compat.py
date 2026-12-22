"""Heuristic portability checks for an ExportedProgram against a target architecture.

The checks are deliberately simple graph walks over node targets and tensor metadata:
* backend-specific attention kernels baked into the graph (instead of generic SDPA),
* FP8 ops / dtypes on targets without FP8,
* bf16 on targets without bf16 (Volta),
* higher-order ops that need a compiler / special runtime (Triton kernels, flex attention,
  autocast regions),
* custom (non-aten) operators that must also be registered in the inference environment,
* aten operators that do not exist in the inference torch version (checked against an op
  inventory dumped from torch 2.14, see `python -m cs13.compat --dump-ops`).
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import torch
from torch import fx

from cs13.capabilities import Capability, get_capability

INFERENCE_TORCH = "2.14"
OPS_DIR = Path(__file__).parent / "ops"

BACKEND_SPECIFIC_ATTENTION = {
    "aten._scaled_dot_product_flash_attention",
    "aten._scaled_dot_product_flash_attention_for_cpu",
    "aten._scaled_dot_product_efficient_attention",
    "aten._scaled_dot_product_cudnn_attention",
    "aten._scaled_dot_product_fused_attention_overrideable",
    "aten._flash_attention_forward",
    "aten._efficient_attention_forward",
}
GENERIC_ATTENTION = "aten.scaled_dot_product_attention"
FP8_OPS = {"aten._scaled_mm", "aten._scaled_grouped_mm", "aten._scaled_mm_v2"}
FP8_DTYPES = {
    torch.float8_e4m3fn,
    torch.float8_e5m2,
    torch.float8_e4m3fnuz,
    torch.float8_e5m2fnuz,
}
# higher-order ops (matched by substring of the node target name) -> (severity, reason)
HIGHER_ORDER_OPS = {
    "triton_kernel_wrapper": (
        "error",
        "user Triton kernel: needs Triton + a supported GPU at inference",
    ),
    "flex_attention": ("error", "flex_attention needs torch.compile/Triton at inference"),
    "wrap_with_autocast": (
        "error",
        "autocast region baked into the graph; cast weights explicitly instead",
    ),
    "wrap_with_set_grad_enabled": (
        "warning",
        "grad-mode region in graph; export under torch.no_grad()",
    ),
}
BUILTIN_NAMESPACES = {"aten", "prims", "_operator", "builtins", "math"}


@dataclass
class Finding:
    severity: str  # "error" | "warning" | "info"
    rule: str
    message: str
    count: int = 0
    examples: list[str] = field(default_factory=list)


def _op_name(target: Any) -> str:
    """'aten.linear.default' -> 'aten.linear' ; python callables -> their qualified name."""
    if isinstance(target, torch._ops.OpOverload):
        return f"{target.namespace}.{target._opname}"
    if isinstance(target, torch._ops.HigherOrderOperator):
        return f"hop.{target.name()}"
    mod = getattr(target, "__module__", None) or ""
    return f"{mod}.{getattr(target, '__name__', str(target))}"


def _overload_name(target: Any) -> str | None:
    """Dispatcher name, e.g. 'aten::linear' or 'aten::add.Tensor'."""
    if not isinstance(target, torch._ops.OpOverload):
        return None
    schema = target._schema
    return f"{schema.name}.{schema.overload_name}" if schema.overload_name else schema.name


def iter_graphs(ep: torch.export.ExportedProgram) -> list[fx.Graph]:
    graphs = [ep.graph]
    for mod in ep.graph_module.modules():
        if isinstance(mod, fx.GraphModule) and mod is not ep.graph_module:
            graphs.append(mod.graph)
    return graphs


def _tensor_dtypes(val: Any) -> list[torch.dtype]:
    if isinstance(val, torch.Tensor):
        return [val.dtype]
    if isinstance(val, list | tuple):
        return [d for v in val for d in _tensor_dtypes(v)]
    return []


def op_inventory(version: str) -> set[str] | None:
    path = OPS_DIR / f"aten-{version}.txt"
    if not path.exists():
        return None
    return {line.strip() for line in path.read_text().splitlines() if line.strip()}


def inspect_program(ep: torch.export.ExportedProgram, cap: Capability) -> list[Finding]:
    ops: Counter[str] = Counter()
    overloads: set[str] = set()
    dtype_nodes: dict[torch.dtype, list[str]] = {}
    for graph in iter_graphs(ep):
        for node in graph.nodes:
            if node.op == "call_function":
                ops[_op_name(node.target)] += 1
                ov = _overload_name(node.target)
                if ov:
                    overloads.add(ov)
            for dt in _tensor_dtypes(node.meta.get("val")):
                dtype_nodes.setdefault(dt, []).append(node.name)
    for name, t in list(ep.state_dict.items()) + list(ep.constants.items()):
        if isinstance(t, torch.Tensor):
            dtype_nodes.setdefault(t.dtype, []).append(name)

    findings: list[Finding] = []

    def add(sev: str, rule: str, msg: str, items: list[str]) -> None:
        findings.append(Finding(sev, rule, msg, len(items), items[:5]))

    # --- attention ---------------------------------------------------------------------
    baked = [op for op in ops if op in BACKEND_SPECIFIC_ATTENTION]
    if baked:
        add(
            "error",
            "attention-backend-baked",
            "backend-specific attention kernel in graph (e.g. from run_decompositions() or a "
            "CUDA trace); export without decompositions to keep the generic SDPA op so the "
            "backend can be chosen at inference",
            baked,
        )
    if GENERIC_ATTENTION in ops:
        add(
            "info",
            "attention-generic",
            f"generic SDPA kept; runtime backends for {cap.name}: "
            + ", ".join(b.name for b in cap.infer_attention),
            [GENERIC_ATTENTION],
        )
    elif "aten._softmax" in ops and not baked:
        add(
            "warning",
            "attention-decomposed",
            "attention appears decomposed into math ops (no fused kernel)",
            ["aten._softmax"],
        )

    # --- precision ---------------------------------------------------------------------
    fp8_ops = [op for op in ops if op in FP8_OPS]
    fp8_tensors = [n for dt in FP8_DTYPES for n in dtype_nodes.get(dt, [])]
    if (fp8_ops or fp8_tensors) and not cap.fp8:
        add(
            "error",
            "fp8",
            f"FP8 ops/tensors but {cap.name} has no FP8 support",
            fp8_ops + fp8_tensors,
        )
    bf16 = dtype_nodes.get(torch.bfloat16, [])
    if bf16 and not cap.bf16:
        add("error", "bf16", f"bfloat16 tensors but {cap.name} has no bf16 support", bf16)
    if cap.compute_dtype != torch.float32 and not dtype_nodes.get(cap.compute_dtype):
        add(
            "warning",
            "compute-dtype",
            f"no {cap.compute_dtype} tensors; model may run slower than necessary",
            [],
        )

    # --- higher-order ops / custom ops ------------------------------------------------------
    for pattern, (sev, reason) in HIGHER_ORDER_OPS.items():
        hits = [op for op in ops if pattern in op]
        if hits:
            add(sev, f"hop-{pattern}", reason, hits)
    custom = [
        op for op in ops if op.split(".")[0] not in BUILTIN_NAMESPACES and not op.startswith("hop.")
    ]
    if custom:
        add(
            "warning",
            "custom-op",
            "non-aten operators; they must be registered in the inference env",
            custom,
        )

    # --- op availability in the inference torch --------------------------------------------
    inventory = op_inventory(INFERENCE_TORCH)
    if inventory is None:
        add("warning", "op-inventory", f"no op inventory for torch {INFERENCE_TORCH}; skipped", [])
    else:
        missing = [ov for ov in overloads if ov.startswith("aten::") and ov not in inventory]
        if missing:
            add("error", "op-missing", f"aten ops not present in torch {INFERENCE_TORCH}", missing)

    add(
        "info",
        "ops",
        f"{len(ops)} distinct ops, {sum(ops.values())} calls",
        [f"{k} x{v}" for k, v in ops.most_common() if not k.startswith("_operator")],
    )
    return findings


def has_errors(findings: list[Finding]) -> bool:
    return any(f.severity == "error" for f in findings)


def format_findings(findings: list[Finding]) -> str:
    lines = []
    for f in sorted(findings, key=lambda f: ("error", "warning", "info").index(f.severity)):
        ex = f" e.g. {', '.join(f.examples)}" if f.examples else ""
        lines.append(f"[{f.severity.upper():7}] {f.rule}: {f.message}{ex}")
    return "\n".join(lines)


def findings_to_json(findings: list[Finding]) -> list[dict[str, Any]]:
    return [asdict(f) for f in findings]


def dump_ops() -> list[str]:
    return sorted(o for o in torch._C._dispatch_get_all_op_names() if o.startswith("aten::"))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Check an exported .pt2 against a target architecture")
    p.add_argument(
        "--dump-ops", action="store_true", help="write the aten op inventory of this torch"
    )
    p.add_argument("--arch", default=None)
    p.add_argument("pt2", nargs="?", type=Path)
    args = p.parse_args(argv)
    if args.dump_ops:
        version = ".".join(torch.__version__.split(".")[:2])
        OPS_DIR.mkdir(exist_ok=True)
        out = OPS_DIR / f"aten-{version}.txt"
        out.write_text("\n".join(dump_ops()) + "\n")
        print(f"wrote {out}")
        return
    if args.pt2 is None or args.arch is None:
        p.error("pt2 and --arch are required")
    findings = inspect_program(torch.export.load(args.pt2), get_capability(args.arch))
    print(format_findings(findings))
    sys.exit(1 if has_errors(findings) else 0)


if __name__ == "__main__":
    main()
