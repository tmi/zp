# 01-init — Plan

High-level plan for the initial version of the torch portability case study. For review before implementation.

## Goals (restated)

- Toy-but-relatable weather forecasting pipeline: synthetic data → model → training → evaluation → inference.
- Train on newest torch (Hopper features), run inference from an exported artifact (`torch.export` `.pt2` + `safetensors`) on **torch 2.14** (Volta, Spark/Blackwell).
- Export step that **detects** (heuristically) non-Volta-compatible ops/dtypes and **fixes** them (low/medium complexity).
- Demonstrate an attention-backend swap: flash attention while training, a trivially installable backend at inference, model code always calling generic `F.scaled_dot_product_attention`.
- Everything should run on CPU locally; GPU-specific behaviour is designed from public specs and documented as "unverified on hardware".

## 1. Project layout & environments

```
cs13-torch-portability/
  pyproject.toml      # uv; extras `train` (torch latest, currently 2.16) and `infer` (torch==2.14.*), declared as uv `conflicts`
  justfile            # val, clean, gen, train, eval, export, check, infer, e2e
  readme.md, summary.md (Status: Incubating)
  src/cs13/
    data.py           # synthetic data generator (xarray)
    grid.py           # lat/lon grid, graph construction (grid <-> coarse mesh)
    model.py          # model definition, torch-2.14 compatible, plain torch
    attention.py      # attention wrapper + backend selection
    train.py          # training loop + checkpoint (safetensors + json config)
    evaluate.py       # metrics: lat-weighted RMSE vs persistence / climatology
    export.py         # build model -> apply fixes -> torch.export -> save .pt2
    compat.py         # ExportedProgram inspection: op/dtype allowlist checks
    infer.py          # load .pt2, autoregressive rollout, write netcdf
  tests/
```

- Two torch versions in one project via uv extras with `[tool.uv] conflicts` (alternative: two sub-projects `train/` and `infer/` if conflicts prove awkward). CPU wheels locally (pytorch CPU index), CUDA indices documented for the real setup (cu12.x for Volta/2.14, cu12.8+/cu13 for Hopper/Blackwell).
- `ty` pinned exactly, `ruff`, `pytest` in `dev` group.
- Model code (`model.py`, `attention.py`, `grid.py`) must import and run under both versions — tests run in both envs.

## 2. Synthetic data

- xarray `Dataset`, dims `(time, lat, lon)`, 6h steps, regular grid kept small (e.g. 5.625° → 32×64; configurable).
- Variables with realistic magnitudes/units: `t2m` (K), `msl` (Pa), `u10`, `v10` (m/s), `q` (kg/kg), `tp` (m, non-negative), `z500` (m²/s²); plus static forcings `lsm`, `orography`, and time forcings (cos/sin of day-of-year / hour, cos/sin lat/lon).
- Dynamics: step 0 = seeded smooth random fields (low-pass filtered noise + latitudinal gradient). Next steps by simple noisy equations, e.g.:
  - advection of `t2m`/`q` by `(u10, v10)` (semi-Lagrangian via interpolation / `np.roll` on periodic lon),
  - diffusion + relaxation to a seasonal/diurnal climatology,
  - winds loosely geostrophic from `msl` gradient,
  - `tp = relu(q - q_sat(t2m)) * k` + noise.
- Pure numpy, generated in memory (optional netcdf dump for inspection), deterministic by seed, seconds to generate. Normalisation stats computed from the training split.
- Sanity signal: trained model must beat persistence on RMSE; a broken pipeline won't.

## 3. Model (anemoi-inspired encoder–processor–decoder)

- **Encoder**: grid nodes → coarser "mesh" nodes via a bipartite graph (kNN / radius on the sphere), message passing implemented with plain `index_add_`/`scatter_reduce` (no torch_geometric at runtime unless it exports cleanly — PyG is optional and I lean towards plain torch to keep the exported graph simple).
- **Processor**: transformer blocks over mesh nodes, attention via `F.scaled_dot_product_attention` (optionally sliding-window/local mask), LayerNorm, GELU MLP.
- **Decoder**: mesh → grid message passing, residual prediction (`x_{t+1} = x_t + Δ`), `tp` through softplus/relu to stay non-negative.
- Input: two previous steps + forcings; output: next step. Rollout autoregressively at inference.
- Graph (edge indices, edge attributes) stored as buffers → part of the exported program / safetensors.

### Deliberate portability hazards (the "challenging" part)

Things the training build uses that are not Volta-friendly, each with a planned export fix:

| Hazard in training | Why problematic on Volta / 2.14 | Export fix |
|---|---|---|
| bf16 weights/activations (autocast + bf16 params) | Volta (sm_70) has no native bf16 | cast to fp16 (or fp32), insert cast at I/O |
| FP8 linear layers in the processor MLP via `torch._scaled_mm` (Hopper, sm_89+) | op unsupported on sm_70; FP8 dtypes | swap module to plain `nn.Linear` with dequantized weights (medium complexity fix) |
| Flash attention backend for SDPA | flash needs sm_80+; FA3 is Hopper-only and a pain to install | see §4 |
| `torch.compile` on training model | Triton kernels; not part of export | export from eager module only; checker flags `triton_kernel_wrapper` HOPs |

The fix is done at module level (swap/convert submodules, cast state dict) before `torch.export`, then re-verified on the graph — simpler and more readable than FX graph surgery; I'd optionally show one small graph-level rewrite (e.g. replacing a flagged op node) for illustration.

## 4. Attention backend swap

- Model always calls `F.scaled_dot_product_attention` through a thin `attention.py` wrapper.
- **Training**: select flash — `torch.nn.attention.sdpa_kernel(SDPBackend.FLASH_ATTENTION)` and, where the installed torch supports it, activating the external FA3/FA4 implementation via torch's flash-attention impl registration API (to be verified against 2.16 docs); otherwise a `torch.library.custom_op` wrapping `flash_attn` as a fallback demonstration.
- **Inference**: `MATH` / `EFFICIENT_ATTENTION` backends (built into every torch wheel, work on Volta), nothing extra to install.
- Key export concern: `torch.export` + decompositions can bake in a backend-specific op (`_scaled_dot_product_flash_attention`, `_scaled_dot_product_cudnn_attention`, custom flash op). The export step ensures the graph keeps the generic `aten.scaled_dot_product_attention` (export with non-flash backend active / preserve the op from decomposition), and the checker flags any backend-specific attention op.

## 5. Training & evaluation

- Loop: AdamW, cosine LR, lat-weighted (cos φ) MSE on normalised fields, bf16 autocast on CUDA, fp32 on CPU; optional multi-step rollout loss (off by default).
- Device auto-detect; tiny CPU config (few minutes max) used for tests/e2e, larger "Hopper" config documented.
- Checkpoint = `model.safetensors` + `config.json` (arch hyper-params, variable list, normalisation stats, graph spec).
- Eval: per-variable lat-weighted RMSE at lead times 6h…N, compared with persistence and climatology; printed table + json.

## 6. Export & compatibility check

`export.py` pipeline:
1. Rebuild the model from `config.json` + `safetensors` (the torch-2.14-compatible code).
2. Apply fixes (dtype cast, FP8 → Linear, attention backend).
3. `torch.export.export` with example inputs (static shapes; optional dynamic batch dim), save `.pt2` alongside a safetensors copy of weights.
4. `compat.py` inspects the `ExportedProgram`:
   - op allowlist/denylist on `node.target` (attention variants, `_scaled_mm`, fp8 ops, triton HOPs, unknown custom-op namespaces),
   - dtype scan of `node.meta["val"]` and parameters/buffers (bf16, float8_*),
   - `ExportedProgram` / serialized schema version vs. what 2.14 can read,
   - report: list of findings with severity; non-zero exit on errors.
5. Numerical check: exported vs. eager outputs within tolerance.

Version question to settle by experiment (locally on CPU): can a `.pt2` exported under 2.16 be loaded by 2.14? Plan:
- **Primary path**: run the export in the `infer` env (torch 2.14) from safetensors — always loadable by construction; this is why model code must be 2.14 compatible.
- **Secondary path**: export under 2.16, load under 2.14 — documented outcome (works / fails and why).

## 7. Inference

- Runs in `infer` env (torch 2.14), depends only on torch + numpy + xarray, never imports training code beyond data/normalisation helpers.
- Loads `.pt2`, generates initial conditions with the same generator (different seed/time range), autoregressive rollout, writes netcdf, reports RMSE vs. generator truth (same metric as eval).

## 8. Tests & tooling

- Data: determinism, value ranges, signal present (persistence RMSE < random).
- Model: shapes, runs on CPU under both torch versions, fp32/fp16 paths.
- Training: loss decreases in a few steps on tiny config.
- Compat checker: flags a deliberately "bad" export (bf16, `_scaled_mm`, flash op), passes the fixed one.
- End-to-end: gen → train (tiny) → export → infer in 2.14 env; inference RMSE beats persistence.
- `just val` runs ruff, ty, pytest in both envs; `just e2e` runs the full flow; `just clean`.

## 9. Docs

- `readme.md`: setup for both envs, pipeline steps, design of the hazards and fixes, what's verified on CPU vs. only assumed for GPUs.
- `summary.md` (Status: Incubating): takeaways / recommended workflow for researchers & engineers.
- Root `readme.md`: new CS13 section.

## Open questions / risks

- **No GPU**: Volta/Hopper/Blackwell behaviour (FP8, flash kernels, bf16 on sm_70, sm_121 support in 2.14 wheels) is based on public docs only — the checker's rules encode that knowledge and the readme will mark them as unverified.
- Exact torch API for registering an external flash attention implementation in 2.16 — needs checking; fallback is the custom-op approach.
- Whether FP8 (`_scaled_mm`) can be exercised on CPU at all; if not, the FP8 layer is tested via a CPU stand-in path and the checker test uses a synthetic graph.
- torch_geometric: use or not? Proposal is plain torch scatter ops for export simplicity; PyG could be added only for graph construction (offline, not exported).
- Grid size / model size defaults — proposal ~32×64 grid, ~1–2M params, so CPU e2e stays within a few minutes.
