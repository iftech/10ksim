"""Show target sightings, verified lookup hits and right-censored trials."""

from pathlib import Path

from src.deployments.waku.discovery.config import BACKENDS

CHECKPOINTS_SECONDS = (30, 60, 120, 300, 600)


def plot_target_peer(trials: list[dict], destination: Path, metric: str = "target_peer") -> None:
    """Empirical success curves, including every valid selected-target trial in the denominator."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(10, 5))
    colors = {"discv5": "#2563eb", "service": "#ea580c"}
    for backend in BACKENDS:
        eligible = [
            trial
            for trial in trials
            if trial["backend"] == backend
            and trial["valid"]
            and trial.get(metric, {}).get("available")
        ]
        if not eligible:
            continue
        found = sorted(trial[metric]["seconds"] for trial in eligible if trial[metric]["found"])
        deadline = max(trial["duration_seconds"] for trial in eligible)
        ax.step(
            [0, *found, deadline],
            [
                0,
                *(100 * i / len(eligible) for i in range(1, len(found) + 1)),
                100 * len(found) / len(eligible),
            ],
            where="post",
            color=colors[backend],
            label=f"{backend}: {len(found)}/{len(eligible)} found",
        )
    ax.set(
        xlabel="Seconds since discovery startup",
        ylabel=(
            "Trials with a verified service lookup hit (%)"
            if metric == "service_lookup"
            else (
                "Searchers meeting the discovery goal (%)"
                if metric == "discovery_goal"
                else "Trials that learned the provider ID (%)"
            )
        ),
        ylim=(0, 105),
    )
    if ax.lines:
        ax.legend()
        deadline = max(trial["duration_seconds"] for trial in trials if trial["valid"])
        for seconds in CHECKPOINTS_SECONDS:
            if seconds <= deadline:
                ax.axvline(seconds, color="gray", linestyle=":", alpha=0.5)
    ax.grid(alpha=0.25)
    fig.tight_layout()
    fig.savefig(destination, dpi=150)
    plt.close(fig)


def plot_pair_latencies(trials: list[dict], destination: Path) -> None:
    """Show individual samples and mark right-censored results at their window end."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, 1, figsize=(11, 8), sharex=True)
    for ax, metric, title in zip(
        axes,
        ("target_peer", "service_lookup"),
        ("Provider ID observed", "Verified rare-service lookup"),
    ):
        for backend, color, shift in (("discv5", "#2563eb", -0.12), ("service", "#ea580c", 0.12)):
            selected = [
                t
                for t in trials
                if t["backend"] == backend and t["valid"] and t.get(metric, {}).get("available")
            ]
            successes = [t for t in selected if t[metric]["found"]]
            timeouts = [t for t in selected if not t[metric]["found"]]
            if selected:
                ax.scatter(
                    [t["trial"] + shift for t in successes],
                    [t[metric]["seconds"] for t in successes],
                    color=color,
                    label=f"{backend}: {len(successes)}/{len(selected)} found",
                    s=30,
                )
                if timeouts:
                    ax.scatter(
                        [t["trial"] + shift for t in timeouts],
                        [t["duration_seconds"] for t in timeouts],
                        color=color,
                        marker="x",
                        label=f"{backend}: timeout at window end",
                        s=45,
                    )
        ax.set(title=title, ylabel="Seconds since searcher discovery startup", ylim=(0, None))
        ax.grid(alpha=0.25)
        if ax.collections:
            ax.legend()
    indices = sorted({t["trial"] for t in trials})
    axes[-1].set_xticks(indices[:: max(1, len(indices) // 15)])
    axes[-1].set_xlabel("Search round index")
    invalid = sum(not t["valid"] for t in trials)
    fig.suptitle(f"Individual observations on shared meshes; {invalid} invalid trials excluded")
    fig.tight_layout()
    fig.savefig(destination, dpi=150)
    plt.close(fig)
