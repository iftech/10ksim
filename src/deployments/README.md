# Running experiments

`deployment.py` at the repository root runs one experiment: it builds the Kubernetes objects
in Python, applies them with `kubectl`, drives the test, deletes what it deployed, and then
runs the experiment's analysis.

## Command line

```shell
uv run python deployment.py [top-level options] <experiment> [experiment options]
```

The top-level options go before the experiment name, the experiment's own after it.

| Top-level option | |
|---|---|
| `--values <file>` | Values file with the experiment's parameters |
| `--config <file>` | Kubeconfig, default `~/.kube/config` |
| `-l`, `--out-folder <dir>` | Run folder. A relative path lands under `src/deployments/experiments/out/` |
| `-v` ... `-vvvv` | Log level, default `-vv` (info) |

Every experiment takes:

| Experiment option | |
|---|---|
| `--namespace <name>` | Namespace to deploy in (required) |
| `--dry-run` | Build the manifests and have the cluster validate them, deploy nothing |
| `--skip-check` | Do not wait for the namespace to be empty before deploying |

The rest of an experiment's options are generated from its config model, one flag per field
(`num_relay_nodes` becomes `--num-relay-nodes`). `deployment.py <experiment> --help` lists
them.

### Values file

A values file sets the same fields in YAML. A flag given on the command line wins over the
file.

```yaml
experiment: nimlibp2p
num_relay_nodes: 100
muxer: quic
image:
  repo: <repo>
  tag: <tag>
```

With an `experiment` key the name can be left off the command line:

```shell
uv run python deployment.py --values my-run.yaml --namespace <namespace>
```

### Notes

- Without `--skip-check` a run waits until the namespace has no objects left, so it will sit
  there if someone else is using the namespace. This holds for `--dry-run` too.
- Everything a run deployed is deleted when it ends, also when it fails.
- A run that finished but whose result is not usable (see `fail_run` below) still writes its
  data and analysis, then exits non-zero.

## Run folder

Default: `src/deployments/experiments/out/<date>_<time>_<random>/`.

```
out.log               # the run's log
events.log            # one JSON event per line, with timestamps
metadata.json         # parameters, time windows, deployed sets, code version
deployment_yamls/     # every manifest that was applied
analysis_data/        # written by the post-run analysis
metrics/              # scraped metrics, <metric>/<label>.csv
plots/
```

The last three depend on the experiment. `metadata.json` is what the analysis tools read, so
a run folder can be analysed again or published later. See
[src/analysis/README.md](../analysis/README.md).

## Sweeps

`Multiple` (`experiments/multi_experiment.py`) runs another experiment once per parameter
set, one after the other with `delay` seconds in between. Each run gets its own subfolder
in the sweep's run folder, named from its parameters. The analysis of every run happens
after the last run has finished.

A sweep is a subclass that names the experiment and yields the parameter sets:

```python
@experiment(name="multi-example")
class MultiExample(Multiple):
    def model_post_init(self, __context) -> None:
        self.config.name = NimLibp2pExperiment.name
        super().model_post_init(__context)

    def get_params_list(self) -> List[dict]:
        return [{"muxer": muxer, "num_relay_nodes": 100} for muxer in ("yamux", "quic")]
```

Each set is laid over the sweep's own values, so the values file holds what the runs share.
A key can be a dotted path (`image.tag`).

Two of the sweeps are steered by environment variables:

| Sweep | Variables (default) |
|---|---|
| `multi_nimlibp2p_kad` | `REGRESSION_VERSIONS` (`2.1.0,2.0.0`), `REGRESSION_MUXERS` (`mplex,yamux,quic`), `REGRESSION_SIZES` (`1000`), `REGRESSION_NUM_NODES` (`1000`), `REGRESSION_NUM_MESSAGES` (`600`), `REGRESSION_COLD_START` (`420`) |
| `multi-shadow-gossipsub` | `SHADOW_SIZES` (`10,30,100`), `SHADOW_MUXERS` (`yamux`), `SHADOW_DISCOVERY` (`static`) |

## Writing an experiment

An experiment is a class in a `.py` file anywhere under `src/deployments/`. The registry
imports every file there at start-up and collects the classes carrying `@experiment`.

```python
class ExpConfig(BaseModel):
    num_nodes: NonNegativeInt = 10
    duration: NonNegativeInt = 60


@experiment(name="my-experiment")
class MyExperiment(BaseExperiment[ExpConfig]):
    """Shown in `deployment.py --help`."""

    async def _run(self):
        await self.deploy(build_nodes(self.namespace, self.config))
        self.log_event("test_start")
        await asyncio.sleep(self.config.duration)
        self.log_event("test_end")
```

- **Config.** The fields of the config model are the experiment's flags and values keys. A
  field's description becomes its help text.
- **`_run`.** The test itself. `add_parser` cannot be overridden; use `add_args` for a flag
  that is not a config field.
- **`self.deploy(...)`** takes Kubernetes client objects or dicts, one or many. It writes
  each manifest to `deployment_yamls/`, applies it, waits for the rollout and registers its
  cleanup.
- **`self.log_event(...)`** appends to `events.log`. The analysis windows are cut from these
  events, so the names have to match the experiment's bridge
  ([POST_RUN_ANALYSIS.md](../analysis/POST_RUN_ANALYSIS.md)).
- **`self.fail_run(reason)`** marks the result as not usable without stopping the run.
  Raising from `_run` skips metadata and analysis while cleanup still deletes the pods.
- **`post_run_analysis`** names the function that analyses the run when it finishes.

Build the objects with the builders in `core/builders.py` and the per-project ones
(`libp2p/builders`, `waku/builders`, `logos_core/builders`, `shadow/builders.py`). The
quickest start is to copy a small experiment such as `experiments/service_discovery.py`.

Do not create a virtual environment under `src/deployments/`: the registry would try to
import it.

## Layout

```
experiments/        # the experiments and base_experiment.py
core/               # builders, k8s_deploy, k8s_rollout, k8s_cleanup, event bridges, pod logs
libp2p/ waku/ logos_core/ logos_storage/ shadow/    # per-project builders and bridges
pod_api_requester/  # builder and client for the in-cluster pod that sends requests to nodes
registry.py         # finds the experiments
utils/              # flag generation from config models
```
