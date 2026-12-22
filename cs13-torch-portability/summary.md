*Status*: Incubating

# CS13 Torch portability — summary

Toy weather model (graph encoder/decoder + transformer processor) trained with torch 2.16 and
served from a `torch.export` artifact with torch 2.14 (last release with Volta support).

Takeaways so far (CPU-verified; GPU runs pending):

* Keep the model code runnable on the oldest torch you need to serve; **export with that torch**
  from safetensors weights. (A 2.16-exported `.pt2` did load in 2.14 here, but that's not guaranteed.)
* Make hardware-specific features swappable modules with identical state dicts (FP8 linear →
  `nn.Linear`, trunk dtype bf16 → fp16), and apply the swap as an explicit export-time fix.
* Keep normalisation/residual in fp32 — physical-unit inputs overflow fp16.
* Call the generic `F.scaled_dot_product_attention` and pick kernels at runtime (`sdpa_kernel`,
  `activate_flash_attention_impl`); don't `run_decompositions()` or the exporting machine's kernel
  choice gets baked in.
* A cheap graph walk over the `ExportedProgram` (ops, dtypes, HOPs, op inventory of the target
  torch) catches the hazards before the artifact reaches the old machine.
