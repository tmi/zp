"""Hardware capabilities ("architectures") the model factory and export checks are keyed on.

Everything GPU-specific here is based on public documentation (NVIDIA compute capability
tables, PyTorch release notes / SDPA docs), not verified on hardware during development.
"""

from __future__ import annotations

import contextlib
import logging
import warnings
from collections.abc import Generator
from dataclasses import dataclass

import torch
from torch.nn.attention import SDPBackend, sdpa_kernel

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Capability:
    name: str
    device: str  # "cpu" | "cuda"
    # Expected CUDA compute capability major version(s); None for CPU.
    sm_major: tuple[int, ...] | None
    # dtype of the model trunk at inference (and autocast dtype during training).
    compute_dtype: torch.dtype
    # Whether the hardware + torch build can run FP8 matmuls (torch._scaled_mm).
    fp8: bool
    # Whether we support training on this architecture in this case study.
    trainable: bool
    # SDPA backends enabled during training / inference.
    train_attention: tuple[SDPBackend, ...]
    infer_attention: tuple[SDPBackend, ...]
    # Try to activate an externally installed flash attention implementation for training
    # (torch.nn.attention.activate_flash_attention_impl), e.g. "FA3" on Hopper.
    train_flash_impl: str | None

    @property
    def bf16(self) -> bool:
        # bf16 tensor cores arrived with Ampere (sm_80); Volta has none.
        return self.name != "volta"


_MATH = SDPBackend.MATH
_FLASH = SDPBackend.FLASH_ATTENTION
_EFFICIENT = SDPBackend.EFFICIENT_ATTENTION
_CUDNN = SDPBackend.CUDNN_ATTENTION

CAPABILITIES: dict[str, Capability] = {
    "cpu": Capability(
        name="cpu",
        device="cpu",
        sm_major=None,
        compute_dtype=torch.float32,
        fp8=False,
        trainable=True,
        # PyTorch ships a CPU flash attention kernel; use it for training and the plain
        # MATH kernel at inference, so the backend swap is visible even on CPU.
        train_attention=(_FLASH,),
        infer_attention=(_MATH,),
        train_flash_impl=None,
    ),
    "rtx": Capability(
        name="rtx",
        device="cuda",
        sm_major=(8,),  # GeForce RTX 3070 = sm_86 (Ampere)
        compute_dtype=torch.bfloat16,
        fp8=False,  # FP8 tensor cores require sm_89+
        trainable=True,
        train_attention=(_FLASH,),  # built-in FlashAttention-2 (sm_80+)
        infer_attention=(_EFFICIENT,),  # mem-efficient (cutlass) kernel, no extra install
        train_flash_impl=None,
    ),
    "volta": Capability(
        name="volta",
        device="cuda",
        sm_major=(7,),  # V100 = sm_70
        compute_dtype=torch.float16,  # no bf16, no FP8 on Volta
        fp8=False,
        trainable=False,
        train_attention=(_EFFICIENT, _MATH),
        infer_attention=(_EFFICIENT, _MATH),  # flash kernels need sm_80+
        train_flash_impl=None,
    ),
    "hopper": Capability(
        name="hopper",
        device="cuda",
        sm_major=(9,),  # H100/H200 = sm_90
        compute_dtype=torch.bfloat16,
        fp8=True,
        trainable=True,
        train_attention=(_FLASH,),
        infer_attention=(_FLASH, _CUDNN, _EFFICIENT),
        train_flash_impl="FA3",  # used if `flash_attn_interface` (FA3) is installed
    ),
    "blackwell": Capability(
        name="blackwell",
        device="cuda",
        sm_major=(10, 12),  # B200 = sm_100, DGX Spark GB10 = sm_121
        compute_dtype=torch.bfloat16,
        # The hardware has FP8, but _scaled_mm support for sm_12x in the torch 2.14 wheels is
        # unverified -- be conservative and dequantize at export.
        fp8=False,
        trainable=False,
        train_attention=(_FLASH,),
        infer_attention=(_EFFICIENT, _MATH),
        train_flash_impl=None,
    ),
}


def get_capability(name: str) -> Capability:
    try:
        return CAPABILITIES[name]
    except KeyError as e:
        raise ValueError(f"unknown architecture {name!r}, choose from {list(CAPABILITIES)}") from e


def detect_capability() -> str:
    """Best-effort mapping of the current machine to one of the architectures."""
    if not torch.cuda.is_available():
        return "cpu"
    major, _ = torch.cuda.get_device_capability()
    for cap in CAPABILITIES.values():
        if cap.sm_major and major in cap.sm_major:
            return cap.name
    return "unknown"


def check_device(cap: Capability, device: str) -> None:
    """Warn if we're about to run `cap` on hardware it wasn't designed for."""
    if device == "cpu":
        if cap.device != "cpu":
            logger.warning("running %s architecture on CPU (simulation mode)", cap.name)
        return
    if not torch.cuda.is_available():
        raise RuntimeError(f"architecture {cap.name} requires CUDA, but CUDA is not available")
    major, minor = torch.cuda.get_device_capability()
    if cap.sm_major is not None and major not in cap.sm_major:
        logger.warning(
            "architecture %s expects sm_%s, found sm_%d%d (%s)",
            cap.name,
            "/".join(f"{m}x" for m in cap.sm_major),
            major,
            minor,
            torch.cuda.get_device_name(),
        )


@contextlib.contextmanager
def attention_backend(
    backends: tuple[SDPBackend, ...], flash_impl: str | None = None
) -> Generator[None]:
    """Restrict `F.scaled_dot_product_attention` to the given backends.

    The model always calls the generic SDPA op; *which* kernel runs is purely a runtime
    decision, which is what makes the trained model portable to machines without flash.
    """
    activated = False
    if flash_impl is not None:
        try:
            from torch.nn.attention import activate_flash_attention_impl

            activate_flash_attention_impl(flash_impl)
            activated = True
            logger.info("activated external flash attention implementation %s", flash_impl)
        except Exception as e:  # not installed / wrong GPU -> fall back to built-in flash
            warnings.warn(
                f"could not activate {flash_impl}, using built-in kernels: {e}", stacklevel=2
            )
    try:
        with sdpa_kernel(list(backends)):
            yield
    finally:
        if activated:
            from torch.nn.attention import restore_flash_attention_impl

            restore_flash_attention_impl()
