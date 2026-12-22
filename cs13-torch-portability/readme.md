# CS13 Torch portability (Hopper → Volta / Blackwell)

A toy-but-relatable ML weather forecasting pipeline used to study **portability of torch models
between GPU generations**: train with the most recent torch on a new GPU (Hopper: bf16, FP8, flash
attention), then run inference from an exported artifact (`torch.export` `.pt2` + `safetensors`)
with **torch 2.14** on an old GPU (Volta, sm_70) or a limited one (Blackwell in a DGX Spark).

Data/model quality is not the goal; the pieces are chosen to look like the real thing (variables,
grids, 6h steps, encoder–processor–decoder graph model, transformer processor) and to use the
ops/kernels that make portability hard.

## Layout

```
src/cs13/
  capabilities.py  architectures (cpu, rtx, volta, hopper, blackwell): dtype, FP8, SDPA backends
  data.py          synthetic ERA5-like data (xarray), 6-hourly, regular 32x64 lat/lon grid
  graph.py         grid <-> mesh kNN bipartite graphs (numpy)
  model.py         model (torch-2.14 compatible, plain torch) + FP8Linear + model factory
  train.py         training loop (torch 2.16)
  evaluate.py      lat-weighted RMSE vs persistence, autoregressive rollout
  export.py        fixes -> torch.export -> compatibility check -> numerical check -> save
  compat.py        heuristic ExportedProgram checker; `ops/aten-2.14.txt` = torch 2.14 op inventory
  verify.py        `just import`: load .pt2 on the target, check, run sample, latency
  inference.py     rollout with the exported artifact, writes forecast.nc + metrics.json
tests/             pytest, run under both torch 2.16 and 2.14
```

## Environments

One uv project, several mutually exclusive extras (`[tool.uv] conflicts`), each synced into its own
venv `.venvs/<extra>` by the justfile:

| extra | torch | used for |
|---|---|---|
| `train-cpu` | 2.16 CPU | training on CPU, lint/type checks |
| `train-cu132` | 2.16 CUDA 13.2 | training on rtx / hopper (needs a recent R5xx driver) |
| `infer-cpu` | 2.14 CPU | **export** (always), CPU inference |
| `infer-cu126` | 2.14 CUDA 12.6 | inference on volta (last torch/CUDA combo with sm_70), rtx |
| `infer-cu130` | 2.14 CUDA 13.0 | inference on hopper, blackwell (sm_12x, aarch64 for DGX Spark) |

Override the mapping with `TRAIN_ENV=...` / `INFER_ENV=...` (e.g. older driver → `INFER_ENV=infer-cu126`).
The machine needs `uv` and `just`; nothing else is installed globally.

## Usage

CPU only (development; what `just val` / `just e2e` run):

```
just val          # ruff, ty (both torch versions), pytest (both torch versions)
just e2e          # = e2e-cpu + e2e-cross-version + e2e-sim, ~4 min on a laptop
```

* `e2e-cpu` — train cpu (2.16) → export cpu→cpu (2.14) → import → inference (must beat persistence).
* `e2e-cross-version` — export with torch 2.16 and load with 2.14 (secondary path).
* `e2e-sim` — the Hopper→Volta/Blackwell fixes simulated on CPU (FP8 via CPU `_scaled_mm`, bf16
  autocast on CPU): an unfixed export must be rejected, a fixed one must load and run.

Per-machine prototype (GPU):

```
just train <arch> [--steps N ...]                       # -> runs/<arch>/{model.safetensors,config.json}
just export <source-arch> <target-arch> <weights> <out>  # torch 2.14 on CPU, anywhere
just import <arch> <out>                                 # on the target: load, check, run sample, latency
just inference <arch> <out>                              # on the target: forecasts + RMSE vs persistence
```

Local RTX sanity check (no model fixes expected, only the attention backend swap
FLASH → EFFICIENT and bf16 trunk):

```
just train rtx
just export rtx rtx runs/rtx exported/rtx
just import rtx exported/rtx
just inference rtx exported/rtx
```

Hopper → Volta / Blackwell:

```
# Hopper machine
just train hopper                                         # bf16 autocast, FP8 processor, flash (FA3 if installed)
just export hopper volta runs/hopper exported/hopper-to-volta
just export hopper blackwell runs/hopper exported/hopper-to-blackwell
# Volta machine                     # DGX Spark
just import volta exported/hopper-to-volta      just import blackwell exported/hopper-to-blackwell
just inference volta exported/hopper-to-volta   just inference blackwell exported/hopper-to-blackwell
```

Useful extra flags: `just export ... --no-fix` (see what the checker reports for the raw source
architecture), `--decompose` (run `run_decompositions()`, a pitfall demo), `just train ... --compile`,
`just check <arch> <model.pt2>` (checker only), `just export-latest ...` (export with torch 2.16).

## Data

`SyntheticWeather` generates `t2m, msl, u10, v10, q, tp, z500` on a 5.625° grid every 6h, with
static `lsm`, `orography` and time forcings (local solar time, day of year). Step 0 is smooth random
anomalies around a seasonal/diurnal climatology; each step advects anomalies with the wind
(semi-Lagrangian), diffuses, relaxes, adds smooth noise; winds are quasi-geostrophic from `msl`,
precipitation comes from supersaturation. Static fields use a fixed "world" seed; trajectories use
different seeds for train (0), validation (1), export samples (7) and inference (2). A trained model
must beat persistence (`--min-skill` in `e2e-cpu`); a broken pipeline doesn't.

## Model

Anemoi-like encoder–processor–decoder, ~0.77M params:
grid (2048 nodes) → kNN message passing → mesh (512 nodes) → 4 pre-LN transformer blocks with
`F.scaled_dot_product_attention` → message passing → grid. Input: 2 past states + forcings,
output: next state (residual, scaled by tendency std; `q`, `tp` clamped ≥ 0).
Normalisation and the residual run in **float32**, only the trunk runs in the compute dtype — raw
`msl` (~1e5 Pa) would overflow fp16 otherwise.

The **model factory** (`build_model(cfg, arch)`) yields per-architecture variants with an identical
state dict:

| arch | trunk dtype | FP8 processor | SDPA train | SDPA inference |
|---|---|---|---|---|
| cpu | fp32 | – | FLASH (CPU kernel) | MATH |
| rtx (sm_86) | bf16 | – | FLASH | EFFICIENT |
| hopper (sm_90) | bf16 | ✓ `torch._scaled_mm` | FLASH, FA3 via `activate_flash_attention_impl` if installed | FLASH/cuDNN/EFFICIENT |
| volta (sm_70) | fp16 | – | (not trained) | EFFICIENT/MATH |
| blackwell (sm_10x/12x) | bf16 | – (conservative) | (not trained) | EFFICIENT/MATH |

## Export: fixes and checks

`export.py` rebuilds the *source* architecture from the 2.14-compatible model code + safetensors,
applies fixes for the *target*, exports on CPU with a dynamic batch dim, and checks the result:

* **FP8 → nn.Linear**: `FP8Linear` modules (FP8 forward via `torch._scaled_mm`, sm_89+) are swapped
  for `nn.Linear` with the master weights.
* **dtype**: trunk cast bf16 → fp16 for Volta (no bf16); stats/residual stay fp32.
* **attention**: the graph keeps the generic `aten.scaled_dot_product_attention`; the kernel is
  picked at runtime with `sdpa_kernel(...)`, so flash is used for training and mem-efficient/math
  at inference without installing anything.

`compat.py` walks the `ExportedProgram` graph(s) and flags: backend-specific attention kernels
(`_scaled_dot_product_flash_attention*`, cuDNN, efficient), FP8 ops/dtypes and bf16 on targets
without support, Triton/flex-attention/autocast higher-order ops, non-aten custom ops, and aten
ops missing from torch 2.14 (op inventory in `src/cs13/ops/aten-2.14.txt`, regenerate with
`just ops-inventory`). Export also compares the artifact against an fp32 eager reference
(error in units of the 6h tendency std; tolerances 1e-3 fp32, 0.05 fp16, 0.15 bf16) and saves
`model.pt2`, `model.safetensors`, `config.json` (incl. fixes + report) and `sample.safetensors`
(inputs, outputs, fp32 reference) for `just import`.

Artifacts are traced on CPU and moved to CUDA at load time with
`torch.export.passes.move_to_device_pass`.

## Verified vs assumed

Verified on CPU (torch 2.16 + 2.14): everything above, including FP8 `_scaled_mm` on CPU, the
checker rejecting an unfixed Hopper→Volta artifact, and a `.pt2` exported with 2.16 loading in 2.14
(same serialization schema 8.20 for this model — not guaranteed in general, hence the primary path
exports with 2.14).

Assumed from public docs, **not run on the respective GPUs yet**: kernel availability per SM
(flash ≥ sm_80, FP8 ≥ sm_89, no bf16 on sm_70), FA3 activation on Hopper, torch 2.14 cu126 working on
Volta, cu130 on DGX Spark (sm_121, aarch64), CUDA 13.2 driver requirements for `train-cu132`.
Results of GPU runs are written to `exported/*/verify-<arch>.json` and `inference-<arch>/metrics.json`.
