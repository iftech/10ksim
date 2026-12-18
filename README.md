# Experiment Deployment & Analysis Toolkit

## Overview
This repository contains internal tools for running, managing, and analyzing experiments on distributed systems.
It is currently used to:
- Launch experiments on Kubernetes clusters
- Collect metrics and logs from previously run experiments
- Analyze experiment metrics (e.g., bandwidth analysis, message reliability, message latency, etc.)

These tools were originally designed to test scalability for nim-libp2p and Waku, but adaptable for a wide variety of experiments.

Note: This is a work in progress. Tooling and folder structure may change in the future.

---

## Dependencies

### uv

Install [uv](https://docs.astral.sh/uv/#installation) and just run:
```shell
uv sync
```
Required python version will be installed if not present in the system, alongside with the necessary requirements.

## Reserve Vaclab during a manual experiment

By default, `deployment.py` reserves Vaclab for the duration of a manual run.
Your kubeconfig needs permission to manage Leases in `vaclab-experiments`.
To run without creating or checking reservations, pass `--no-reserve` before
the experiment name or use it with a values file.

```sh
uv run python deployment.py --values config.yaml
uv run python deployment.py --no-reserve --values config.yaml
```

Each reserved run creates a unique five-minute Lease and renews it every minute until
the experiment returns. A failed initial reservation prevents deployment.
Completion, errors, Ctrl+C and graceful termination trigger release. After a
crash or failed release, the reservation expires five minutes after the last
successful renewal. Renewal failures are logged and retried while the experiment
continues. A long API outage can leave the run unprotected. Dry runs create no
Lease. Manual runs can overlap, including runs with their own reservations.

For experiments launched outside 10ksim, such as status-benchmarks, use a
fixed-duration reservation from the 10ksim checkout with your Vaclab kubeconfig.

```sh
uv run python reservations.py list
uv run python reservations.py create --name alberto-status --duration 26h
```

Choose a unique name and include setup and cleanup time. Durations use minutes
(`30m`), hours (`26h`) or days (`2d`). Release your reservation when finished.

```sh
uv run python reservations.py delete --name alberto-status
```

Reservations can overlap. Expired Leases are ignored and their names can be
reused. If you need longer, create a second reservation before the first expires.
Pass `--config PATH` before the subcommand to select a specific kubeconfig.

The Run nodes workflow passes `--respect-reservations` to `deployment.py` for
every dispatch, including manual dispatches in GitHub. This mode checks once
before deployment and creates no reservation. An active reservation ends the
job successfully with a skip summary. If the check fails, the job fails before
deployment. A new reservation cannot stop a run that already passed the check.

### One-time cluster setup

Apply the manifest before running experiments with reservations enabled.

```sh
kubectl apply -f deployment-utilities/kubernetes-utilities/reservations.yaml
kubectl auth can-i list leases.coordination.k8s.io -n vaclab-experiments \
  --as=system:serviceaccount:libp2p-team:github-experiment-runner
```

The workflow kubeconfig must use the bound service account or another identity
with list access. The manifest leaves the reservation-manager Role unbound.
Administrators can grant trusted users that Role in `vaclab-experiments` if
needed. It permits managing all Leases in that namespace, including other
users' reservations. Only Leases labeled `vaclab.io/experiment-reservation=true`
are considered by the checker.

## Repository Structure

```
analysis/
  ├── scrape.py               # Scrape tool
  ├── example_log_analysis.py # Analysis tool
  ├── scrape.yaml             # Scrape config
deployment/
  ├── docker_utilities/       # Dockerfiles & resources to build experiment containers
  ├── kubernetes-utilities/   # Services required on Kubernetes for certain experiments
  ├── experiment_scripts/     # Legacy bash scripts for deployments
experiments/
  ├── deployment.py           # Experiment deployment script (generates & deploys)
  ├── README.md               # Usage guide for deployment script
```

---

### `./experiments/`
Python scripts and Kubernetes templates for generating deployments and running experiments.

`deployment.py`:
- Generates Kubernetes manifests for experiments
- Deploys them to the cluster
- Automatically cleans up resources on completion or abort

See `./experiments/README.md` for usage instructions.

---

### `./analysis/`
Tools for scraping metrics and analyzing results.

#### Scraping
`scrape.py`:
- Queries metric sources and creates plots.
- Metrics to scrape and plots to generate are defined in `scrape.yaml`

#### Analysis
`log_analysis.py`
- Processes scraped data
- Further analyses (eg. check that messages appear in store nodes)
- Generates plots (eg. message time distribution plots)

---

## Typical Workflow

1. Run an experiment
   ```
   cd experiments
   python ./deployment.py --config ~/sapphire.yaml waku-regression-nodes --workdir ./workdir
   ```

2. Scrape data from the finished experiment
   ```
   cd analysis
   python3 scrape.py
   ```

3. Analyze results
   ```
   python3 log_analysis.py
   ```

---

## Contributing

### CI

Every pull request targeting `master` is checked automatically by GitHub Actions:
- **Lint** — unused imports (autoflake), import order (isort), formatting (black)
- **Tests** — all unit tests under `src/`

PRs with failing checks should be fixed before merging.

### Local setup (one-time)

Install the pre-push git hook so formatting issues are caught before they reach GitHub:

```shell
make install-hooks
```

### Before committing

Run the auto-formatter — it fixes unused imports, import order, and code style in one shot:

```shell
make format
```

To check without modifying files (same checks CI runs):

```shell
make check
```

### Running tests locally

```shell
uv run pytest
```

To include a coverage report:

```shell
uv run pytest --cov=src --cov-report=term-missing
```
