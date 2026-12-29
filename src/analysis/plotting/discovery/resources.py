"""Resource use, discovery message traffic and peer-list diagnostics."""

import math


def plot_resources(arms, out):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    _usage(arms, out, plt)
    _protocols(arms, out, plt)
    _outgoing(arms, out, plt)


def _usage(arms, out, plt):
    fig, axes = plt.subplots(6, 1, figsize=(11, 12), sharex=True)
    for backend, arm in arms.items():
        points = arm["resources"]["timeline"]
        for axis, key, label, scale in zip(
            axes,
            [
                "cpu_seconds_per_second",
                "rss_bytes",
                "pod_tx_bytes_per_second",
                "pod_rx_bytes_per_second",
                "ads_expired_per_second",
                "affected_nodes",
            ],
            [
                "CPU (cores)",
                "RSS (MiB)",
                "Pod TX (KiB/s)",
                "Pod RX (KiB/s)",
                "Expiries/s (sum)",
                "Anomalous polls",
            ],
            [1, 2**20, 1024, 1024, 1, 1],
        ):
            axis.plot(
                [p["seconds"] / 60 for p in points],
                [p.get(key, math.nan) / scale for p in points],
                label=backend,
            )
            axis.set_ylabel(label)
            axis.grid(alpha=0.25)
    axes[0].legend()
    axes[0].set_title("Median per resident and peer-list anomalies per interval")
    axes[-1].set_xlabel("Minutes since discovery started")
    fig.tight_layout()
    fig.savefig(out / "resources.png", dpi=150)
    plt.close(fig)


def _protocols(arms, out, plt):
    layers = {
        "discv5": ("Discv5 UDP payload", ["discv5_out", "discv5_in"]),
        "service": (
            "Encoded messages",
            ["service_sent", "service_reply", "kad_sent", "kad_received"],
        ),
    }
    fig, axes = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    for axis, (backend, (title, names)) in zip(axes, layers.items()):
        points = arms[backend]["resources"]["timeline"]
        for name in names:
            key = name + "_bytes_per_second"
            if any(key in point for point in points):
                axis.plot(
                    [p["seconds"] / 60 for p in points],
                    [p.get(key, math.nan) / 1024 for p in points],
                    label=name,
                )
        if axis.lines:
            axis.legend()
        else:
            axis.text(0.5, 0.5, "No counter samples", transform=axis.transAxes, ha="center")
        axis.set(title=title, ylabel="Median KiB/s per node")
        axis.grid(alpha=0.25)
    axes[-1].set_xlabel("Minutes since discovery started")
    fig.suptitle("Different accounting layers • service receive counts replies only")
    fig.tight_layout()
    fig.savefig(out / "protocol_bandwidth.png", dpi=150)
    plt.close(fig)


def _outgoing(arms, out, plt):
    fig, (comparison, breakdown) = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    for backend, label in (
        ("discv5", "Discv5 UDP payload"),
        ("service", "Service discovery (KAD + CD)"),
    ):
        points = arms[backend]["resources"]["timeline"]
        minutes = [p["seconds"] / 60 for p in points]
        rates = [p.get("mean_discovery_out_bytes_per_second", math.nan) / 1024 for p in points]
        if any(math.isfinite(rate) for rate in rates):
            comparison.plot(minutes, rates, label=label)
            if backend == "service":
                breakdown.stackplot(
                    minutes,
                    *[
                        [p.get("mean_" + part + "_per_second", math.nan) / 1024 for p in points]
                        for part in ("kad_sent_bytes", "service_sent_bytes")
                    ],
                    labels=["Kademlia", "Service messages"],
                    alpha=0.8,
                )
        else:
            comparison.plot([], [], label=label + " unavailable")
    comparison.legend()
    if breakdown.collections:
        breakdown.legend()
    else:
        breakdown.text(
            0.5, 0.5, "No paired KAD and CD counters", transform=breakdown.transAxes, ha="center"
        )
    for axis in (comparison, breakdown):
        axis.set_ylabel("Mean outgoing KiB/s per node")
        axis.set_ylim(bottom=0)
        axis.grid(alpha=0.25)
    comparison.set_title("Discovery traffic estimates • UDP payload vs encoded messages")
    breakdown.set_title("Service discovery outgoing traffic")
    breakdown.set_xlabel("Minutes since discovery started")
    fig.tight_layout()
    fig.savefig(out / "outgoing_bandwidth.png", dpi=150)
    plt.close(fig)
