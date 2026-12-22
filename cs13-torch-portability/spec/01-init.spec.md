Your task is to write a case study for portability of torch models between various GPU models.

This case study will be used to inform ML researchers and ML engineers via a reasonably documented
toy problem on how to best proceed in a real world, complicated situation.

The domain in question is ML in weather forecasting. The first task is thus to write a very
simple training pipeline, including synthetic data generation, model implementation, training
loop, evaluation; as well as inference pipeline. It is not important for the data or the model
to be meaningful or realistic, they have to be:
 - relatable -- using similar data shapes and model components that used in real situations
 - challenging -- we want to utilize kernels and ops that make portability difficult

Regarding the portability, consider a case where we would like to train a reasonably new
GPU (Hopper) but run inference on an older one (Volta) or a limited one (Blackwell in a Spark).
The portability plan is to:
 - define the model code in a way that is compatible with torch 2.14,
 - implement the training pipeline with most recent torch, so that Hopper features can be utilized,
 - the model itself will be exported via `torch.export` / `pt2` and `safetensors`,
 - the inference will run with the exported artifact and torch 2.14.

The choice of 2.14 is that it is the last which supports Volta.
However, the export itself needs to verify / fix, heuristically, whether the ExportedProgram object
uses only kernels/ops available at Volta.
Design the model so that in the export step, we do some low-to-medium complexity fix of the model.
Additionally, consider demonstrating attention fix -- say we want the model use flash attention
but dont want to bother installing that on Volta/Spark+Blackwell -- hence we would like to utilize
a generic `torch.nn.functional.scaled_dot_product_attention`, register flash attention as the backend
during training, but some other "worse in performance but trivial to install" during inference.

Attempt to use as-plain-as-possible torch for the model definition, possibly with torch geometric
or other on-top-of-torch libraries. Keep in mind the model-performance-on-the-task is not the goal
here, simplicity is. In particular, anemoi framework for ML models in weather forecasting should
serve as an inspiration for you regarding model architecture patterns, not as a layer to hide details
in.

Regarding data generation, either for training or for inference, try to mirror the usual structure
of variables (temperature, precipitation, ...) and spatiality (lat, lon) and temporality (eg 6h steps).
You can utilize anything that would be the easiest: plain numpy, xarray, earthkit, ...
The data should not come from any external data source -- simply generate random data (that perhaps
are close in magnitude), but they dont need to be meaningful. You should encode some simple signal
in the data (ie, generate first step fully random with a seed, subsequent steps are driven by some
noisy equations), so that if something is completely off with model training/inference, we would notice it.
The reason for not retrieving real data is that we want this to be fast, with minimal network/disk IO.

You will not have access to any GPU during development, hence try to best guess how to implement
everything in such enviroment based on publicly available specs and informations. Try to execute as
much as possible in the local environment, with CPU only.
