"""Population discovery curves and per-resident heatmaps."""

from pathlib import Path

import numpy as np


def plot_curves(rows: list, out: Path, denominator: int):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    specs = [
        ("discovered", "discovered_peers.png", "Other resident IDs ever observed", False),
        ("known", "known_peers.png", "Other residents currently in the peer store", False),
        ("connected", "connected_peers.png", "Connected resident peers", False),
        (
            "discovered_backend",
            "discovery_origin.png",
            "Resident IDs observed with backend origin",
            False,
        ),
        ("discovered", "coverage.png", "Other residents ever observed (%)", True),
    ]
    for metric, filename, ylabel, percent in specs:
        fig, ax = plt.subplots(figsize=(10, 5))
        for backend, color in (("discv5", "#2563eb"), ("service", "#ea580c")):
            selected = [
                row for row in rows if row["backend"] == backend and row["metric"] == metric
            ]
            scale = 100 / denominator if percent else 1

            def values(key):
                return [
                    float(row[key]) * scale if row[key] is not None else np.nan for row in selected
                ]

            x = [row["elapsed_seconds"] for row in selected]
            ax.step(x, values("median"), where="post", color=color, label=f"{backend} median")
            ax.fill_between(
                x,
                values("p10"),
                values("p90"),
                color=color,
                alpha=0.18,
                step="post",
                label=f"{backend} 10–90% of nodes",
            )
        ax.set(
            xlabel="Seconds since each node's discovery startup",
            ylabel=ylabel,
            ylim=(0, 105 if percent else 1.05 * denominator),
            xlim=(0, max(row["elapsed_seconds"] for row in rows)),
        )
        ax.axhline(100 if percent else denominator, color="#777777", linestyle="--", linewidth=0.6)
        ax.legend()
        ax.grid(alpha=0.25)
        fig.tight_layout()
        fig.savefig(out / filename, dpi=150)
        plt.close(fig)


def plot_heatmap(backend: str, pods: list, aligned: dict, grid: list, denominator: int, out: Path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    data = np.array(
        [
            [
                point["discovered"] * 100 / denominator if point is not None else np.nan
                for point in aligned[pod]
            ]
            for pod in pods
        ]
    )
    cmap = plt.get_cmap("viridis").copy()
    cmap.set_bad("#eeeeee")
    fig, ax = plt.subplots(figsize=(10, max(4, min(12, len(pods) / 40))))
    step = grid[1] - grid[0]
    view = ax.imshow(
        np.ma.masked_invalid(data),
        aspect="auto",
        interpolation="nearest",
        cmap=cmap,
        vmin=0,
        vmax=100,
        extent=(-step / 2, grid[-1] + step / 2, len(pods) - 0.5, -0.5),
    )
    ticks = sorted(set(np.linspace(0, len(pods) - 1, min(10, len(pods)), dtype=int)))
    ax.set_yticks(ticks, [pods[index].rsplit("-", 1)[-1] for index in ticks])
    ax.set(
        xlabel="Seconds since each node's discovery startup",
        ylabel="Resident ordinal",
        title=f"{backend}: every resident (grey = unavailable)",
        xlim=(0, grid[-1]),
    )
    fig.colorbar(view, ax=ax, label="Other resident IDs ever observed (%)")
    fig.tight_layout()
    fig.savefig(out / f"per_node_{backend}.png", dpi=150)
    plt.close(fig)
