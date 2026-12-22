"""Grid <-> mesh bipartite graphs (anemoi-style encoder/decoder graphs), built with numpy."""

from __future__ import annotations

import numpy as np


def latlon_to_xyz(lat_deg: np.ndarray, lon_deg: np.ndarray) -> np.ndarray:
    lat = np.deg2rad(lat_deg)
    lon = np.deg2rad(lon_deg)
    return np.stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)], axis=-1)


def regular_latlon(nlat: int, nlon: int) -> tuple[np.ndarray, np.ndarray]:
    """Flattened (row-major) cell-centre coordinates of a regular grid, in degrees."""
    d = 180.0 / nlat
    lat = np.linspace(-90 + d / 2, 90 - d / 2, nlat)
    lon = np.arange(nlon) * 360.0 / nlon
    la, lo = np.meshgrid(lat, lon, indexing="ij")
    return la.reshape(-1), lo.reshape(-1)


def knn_edges(src_xyz: np.ndarray, dst_xyz: np.ndarray, k: int, from_src: bool) -> np.ndarray:
    """Edges (2, E) as [src, dst].

    from_src=True: every *source* node sends to its k nearest destination nodes (encoder).
    from_src=False: every *destination* node receives from its k nearest sources (decoder).
    """
    dist = np.linalg.norm(src_xyz[:, None, :] - dst_xyz[None, :, :], axis=-1)  # (Ns, Nd)
    if from_src:
        nn = np.argsort(dist, axis=1, kind="stable")[:, :k]  # (Ns, k)
        src = np.repeat(np.arange(len(src_xyz)), k)
        dst = nn.reshape(-1)
    else:
        nn = np.argsort(dist, axis=0, kind="stable")[:k, :]  # (k, Nd)
        src = nn.T.reshape(-1)
        dst = np.repeat(np.arange(len(dst_xyz)), k)
    return np.stack([src, dst]).astype(np.int64)


def edge_features(src_xyz: np.ndarray, dst_xyz: np.ndarray, edges: np.ndarray) -> np.ndarray:
    """Relative position (3) + chord length (1), scaled to O(1)."""
    rel = dst_xyz[edges[1]] - src_xyz[edges[0]]
    length = np.linalg.norm(rel, axis=-1, keepdims=True)
    scale = length.max() + 1e-12
    return np.concatenate([rel / scale, length / scale], axis=-1).astype(np.float32)


def build_graphs(
    nlat: int, nlon: int, mesh_nlat: int, mesh_nlon: int, k_enc: int, k_dec: int
) -> dict[str, np.ndarray]:
    grid_xyz = latlon_to_xyz(*regular_latlon(nlat, nlon))
    mesh_xyz = latlon_to_xyz(*regular_latlon(mesh_nlat, mesh_nlon))
    enc = knn_edges(grid_xyz, mesh_xyz, k_enc, from_src=True)
    dec = knn_edges(mesh_xyz, grid_xyz, k_dec, from_src=False)
    enc_deg = np.bincount(enc[1], minlength=len(mesh_xyz))
    if (enc_deg == 0).any():
        raise ValueError("some mesh nodes receive no encoder edges; increase k_enc")
    return {
        "mesh_xyz": mesh_xyz.astype(np.float32),
        "enc_edges": enc,
        "enc_attr": edge_features(grid_xyz, mesh_xyz, enc),
        "enc_inv_deg": (1.0 / enc_deg).astype(np.float32),
        "dec_edges": dec,
        "dec_attr": edge_features(mesh_xyz, grid_xyz, dec),
        "dec_inv_deg": np.full(len(grid_xyz), 1.0 / k_dec, dtype=np.float32),
    }
