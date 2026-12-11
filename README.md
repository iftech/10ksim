# 10ksim

DST tooling to run experiments on a Kubernetes cluster and analyse them afterwards.

One command deploys the nodes, drives the test, cleans the namespace up and then runs the
analysis for that run: message delivery and latency from the node logs, resource and mesh
metrics from VictoriaMetrics, and the standard plots.

It started as the scalability tests for nim-libp2p and Waku and now also covers the Logos
nodes and runs inside the Shadow simulator.

## Setup

- [uv](https://docs.astral.sh/uv/#installation), then `uv sync`. It installs the right Python
  and the dependencies.
- `kubectl` in `$PATH`. Deployments are applied through it.
- A kubeconfig for the cluster. `~/.kube/config` is used unless `--config` says otherwise.

## Running an experiment

```shell
uv run python deployment.py --config ~/lab.yaml nimlibp2p --namespace <namespace> --dry-run
```

`--dry-run` builds every manifest and has the cluster validate it without deploying anything.
Drop it for a real run.

Parameters come from the experiment's flags, from a values file, or both:

```shell
uv run python deployment.py --values my-run.yaml --namespace <namespace>
```

```yaml
# my-run.yaml
experiment: nimlibp2p
num_relay_nodes: 100
num_messages: 300
muxer: quic
```

`uv run python deployment.py --help` lists the experiments and
`uv run python deployment.py <experiment> --help` lists one experiment's parameters.

A run takes as long as the test does, so keep the machine awake (`caffeinate -s` on a Mac).

See [src/deployments/README.md](src/deployments/README.md) for the CLI, the run folder,
sweeps and how to write an experiment.

## After the run

Everything a run produces goes in its run folder: the manifests, `events.log`,
`metadata.json`, and whatever its analysis wrote (`analysis_data/`, `metrics/`, `plots/`).

The analysis runs by itself at the end of the run. To run it again later, or to publish a
run to the DST dashboard:

```shell
uv run python -m src.analysis.rerun_post_run <run folder>
uv run python -m src.analysis.publish_run <run folder>
```

See [src/analysis/README.md](src/analysis/README.md).

## Experiments

| Name | What it runs |
|---|---|
| `nimlibp2p` | GossipSub regression run: nodes plus a publisher, delivery and latency from the logs |
| `nimlibp2p-degraded` | The regression run over a slow, jittery, lossy link |
| `nimlibp2p-churn` | The regression run where a share of the nodes drop out and rejoin |
| `nimlibp2p-partition` | The network forms as two halves that meet later |
| `nimlibp2p-partition-cut` | One formed network is cut in two and healed |
| `multi_nimlibp2p`, `multi_nimlibp2p_kad` | Sweeps of `nimlibp2p` over versions, muxers and sizes |
| `shadow-gossipsub` | The GossipSub run inside the Shadow simulator, in one pod |
| `multi-shadow-gossipsub` | Sweep of `shadow-gossipsub` over sizes and muxers |
| `kad-dht` | Kademlia DHT |
| `service-discovery` | libp2p service discovery with advertisers and discoverers |
| `connmanager`, `connmanager-*-scale` | Connection manager scenarios and their scale sweeps |
| `gossipsub-priority-queues` | GossipSub priority queues with slow peers |
| `waku` | Waku relay nodes with a publisher |
| `multi-waku` | Sweep of `waku` |
| `logos-messaging` | Relay nodes on the Messaging API, optional Store and Edge nodes |
| `full-logos-delivery` | Relay, filter, lightpush and store nodes in one network |
| `logos-storage` | Private storage network with a file transfer check, optionally over Mix |
| `core` | Logos Core delivery nodes |
| `run-nodes` | Groups of nodes from given images; reports which exited non-zero |
| `multi` | Base for the sweeps: runs another experiment once per parameter set |

## Repository layout

```
deployment.py              # entry point: picks the experiment and runs it
src/
  deployments/             # experiments and what they deploy
    experiments/           # the experiments (one class each, found by the registry)
    core/                  # Kubernetes builders, deploy, rollout, cleanup, event bridges
    libp2p/ waku/ logos_core/ logos_storage/ shadow/   # per-project builders and helpers
    pod_api_requester/     # the in-cluster pod that publishes messages to nodes
  analysis/                # everything after the run
    post_run/              # the analysis each experiment runs when it finishes
    mesh_analysis/         # log analysis: readers, tracers, analyzers
    metrics/               # VictoriaMetrics scrape
    plotting/              # plots from scraped metrics
dst_dashboard/             # DST dashboard (API and frontend), deployed separately
deployment-utilities/      # Dockerfiles for helper images, the kaniko build script
scrape.py                  # template: scrape and plot several runs together
log_multi_analysis.py      # template: log analysis over several run folders
```

`.github/workflows/run-nodes.yml` runs an experiment from a values file kept in another
repository (manual trigger).

## Contributing

CI runs on every pull request to `master`: unused imports (autoflake), import order (isort),
formatting (black) and the tests.

```shell
make install-hooks   # once: pre-push hook that runs the format check
make format          # fix imports and formatting
make check           # the same checks CI runs, without changing files
uv run pytest
```
