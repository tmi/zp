"""Small end-to-end run of the CLI entry points (train -> export -> verify -> inference)."""

from __future__ import annotations

import json
from pathlib import Path

from cs13 import export, inference, train, verify


def test_pipeline(tmp_path: Path) -> None:
    run = tmp_path / "run"
    meta = train.train(
        train.parse_args(
            [
                "--arch",
                "cpu",
                "--out",
                str(run),
                "--steps",
                "3",
                "--batch-size",
                "2",
                "--train-len",
                "40",
                "--val-len",
                "20",
                "--log-every",
                "1",
            ]
        )
    )
    assert (run / "model.safetensors").exists() and meta["arch"] == "cpu"

    out = tmp_path / "exported"
    rc = export.run_export(
        export.parse_args(
            [
                "--source-arch",
                "cpu",
                "--target-arch",
                "cpu",
                "--weights",
                str(run),
                "--out",
                str(out),
            ]
        )
    )
    assert rc == 0 and (out / "model.pt2").exists()
    assert json.loads((out / "config.json").read_text())["export"]["numerical_error"] < 1e-3

    assert verify.verify(verify.parse_args(["--arch", "cpu", "--repeats", "1", str(out)])) == 0
    rc = inference.run(
        inference.parse_args(
            ["--arch", "cpu", "--length", "16", "--n-lead", "2", "--n-init", "2", str(out)]
        )
    )
    assert rc == 0 and (out / "inference-cpu" / "forecast.nc").exists()
