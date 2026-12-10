# Purpose
This tool helps with setting up and running tests.

Primarily, it:
- Generates deployment yamls using helm
- Applies the kubernetes deployments
- Adds callbacks to ensure kubernetes deployments are always cleaned up
- Waits for the experiment to finish

However, it is flexible enough that it can be adapted to other workflows.

# Example usage
Run commands from the repository root:

```shell
python ./deployment.py -vv --config ~/.kube/config nimlibp2p --namespace nimlibp2p
```
This runs `nimlibp2p` with its default experiment parameters. Pass `--values` to load
parameters from a YAML file, as described below.

> ⚠️ **Warning**
>
> For long-running experiments, make sure your computer doesn't fall asleep. A good way to do this on Mac is to use `caffeinate` like this:
>
> `caffeinate -s -m -i python ./deployment.py -vv --config ~/.kube/config nimlibp2p --namespace nimlibp2p`

## Passing experiment variables as YAML

Create a file such as `experiment.yaml`. Put experiment configuration fields at the
top level, using their Python field names (underscores), rather than the hyphenated
CLI flag names. For example, `--num-relay-nodes` becomes `num_relay_nodes`:

```yaml
experiment: nimlibp2p
num_relay_nodes: 30
num_messages: 20
message_size_bytes: 1000
muxer: quic
capture_pod_logs: true
image:
  repo: soutullostatus/dst-test-node
  tag: "v2.3.0-15af9c59"
```

Use YAML numbers, booleans, lists, and nested mappings for the corresponding
configuration types. For example, `image` above is a mapping with `repo` and `tag`.
Do not wrap these fields in a `config:` section.

Pass the file with the top-level `--values` option:

```shell
python ./deployment.py -vv --config ~/.kube/config --values ./experiment.yaml \
  --namespace nimlibp2p
```

The `experiment` key selects the registered experiment, so the command can omit
the experiment subcommand. You can also name it explicitly and override individual
variables:

```shell
python ./deployment.py -vv --config ~/.kube/config --values ./experiment.yaml \
  nimlibp2p --namespace nimlibp2p --num-messages 100
```

In this example, `num_messages` is `100`. Explicit CLI configuration values take
precedence over YAML values; fields omitted from both use the experiment's defaults.
The explicit experiment subcommand also takes precedence over the YAML `experiment`
key. If the file has no `experiment` key, supply the subcommand on the CLI.

Keep runner options on the CLI: `--config`, `--values`, `--out-folder`, and `-v`
belong before an explicit subcommand; `--namespace` (required), `--dry-run`, and
`--skip-check` belong after it. YAML supplies the experiment configuration, while
these options control the runner.

Available variables depend on the selected experiment. Inspect its `ExpConfig`
model or view its CLI help:

```shell
python ./deployment.py nimlibp2p --help
```

## Logos Storage: startup, Mix and file transfer

`logos-storage` starts one bootstrap node and two ordinary storage nodes by default.
The example in [startup.yaml](../../deployment-utilities/experiment_scripts/logos-storage/startup.yaml)
uses four ordinary nodes and four additional Mix relays. With `verify_transfer: true`,
it uploads a fresh random 1 MiB file to `storage-nodes-0` and verifies downloads
on nodes 1, 2, and 3. This creates ten pods: bootstrap, four relays, four ordinary
nodes, and the central requester. Each ordinary pod also contains a verifier
sidecar; it does not add another pod. Bootstrap and relay pods have no verifier.

Set `verify_transfer: false` for startup only, without a requester or verifiers.
Set `mix_enabled: false` for direct downloads without the relay group.
`num_nodes` counts ordinary nodes only; increasing it also adds transfer recipients.

The coordinator and sidecars use the same `requester_image`. The example selects
`albertodst/pod-api-requester:logos-storage-v3`, which is published for Linux
amd64 and includes the streaming verifier. Version 2 uses the background-download
API and does not provide the verifier sidecar.
The Storage image is `albertodst/logos-storage:k8s-smoke-a77ce20d`, built from
upstream commit `a77ce20d` using `docker/storage.Dockerfile`. This version removes
network presets and `--no-bootstrap-node`: the private bootstrap starts without
bootstrap peers, while the other nodes obtain its SPR through the entrypoint.
The example's Storage and requester images target Linux amd64 workers.

To rebuild the Storage image from a clean `logos-storage-nim` checkout at that
commit (these commands build and publish only; they do not launch an experiment):

```shell
docker buildx build --platform linux/amd64 --file docker/storage.Dockerfile \
  --tag albertodst/logos-storage:k8s-smoke-a77ce20d --load .
docker push albertodst/logos-storage:k8s-smoke-a77ce20d
```

The central requester generates the upload in 64 KiB chunks, computing its
SHA-256 while sending `POST /api/storage/v1/data` to node 0. It receives the file
CID and records the upload's hash and byte count. For each receiver, the runner
then sends the expected CID, hash, size, transport, and deadline to
`POST /storage/download` on the central requester.

The central requester resolves that receiver's pod IP and sends only JSON to its
verifier at port `8646`. The sidecar runs
`python -m routers.storage_verifier --port 8646 --storage-port 8080` and calls:

```http
GET http://127.0.0.1:8080/api/storage/v1/data/<cid>/network/stream?transport=mix
```

Direct runs use `transport=direct`. Storage fetches blocks through the selected
transport, stores them, and streams the file to the sidecar over localhost.
The verifier consumes 64 KiB chunks, calculates SHA-256, counts actual bytes,
and discards the chunks. It writes no payload file and never buffers the full
response. Success requires a normal end of response plus matching size and hash.
Truncated Content-Length, incorrect byte counts, or checksum mismatches fail.

During downloads, file contents remain between Storage nodes and each receiver's
local verifier. Only small JSON receipts reach the central requester and runner.
There is no second verification read, progress polling, local-read fallback, or
background-download POST. A missing verifier is an error; the coordinator never
falls back to streaming file contents itself.

This verifies the completed network stream. It does not independently prove that
every block remains readable from disk after the stream ends. The plain
`GET /api/storage/v1/data/<cid>` endpoint can fetch missing blocks when the
manifest is local, so it cannot establish local completeness. Likewise,
`active: false` from background progress is not a successful completion result.

The sidecar exposes `/healthz` and needs neither a requester config file nor
Kubernetes API access. Its destination is fixed to `127.0.0.1` and the configured
Storage port. It permits one download at a time per pod. The central requester
uses a namespace Role/RoleBinding to discover pods and services, a ConfigMap, and
a NodePort service. Readiness waits for both Storage and the sidecar HTTP APIs.

`file_size_bytes` controls payload size. `download_concurrency` limits active
receiver operations (default 3). Each receiver gets its own
`transfer_timeout` deadline (default 600 seconds) when its slot becomes available.
This covers pod lookup, verifier queueing, streaming, verification, and retries.
The central requester forwards only the remaining budget to the sidecar.
A retry starts a new stream and checksum within the original receiver deadline;
Storage may reuse blocks already cached during the previous attempt.
Increasing file size does not increase the verifier's buffer size; it does
increase Storage disk use, transfer duration, and local CPU work.

`file_transfer.json` records the transport, upload receipt and shared CID,
plus one result per receiver with actual SHA-256, actual byte count, streaming
duration, retry count, and `verified: true` on success.
The report identifies `download_mode: stream`, `verification: sha256`, and
`verification_location: receiver_pod`.
A receiver passes only if its receipt matches the upload and confirms pod-local
verification with the selected transport. All receivers are checked even if one
fails. Hash/size mismatches and invalid requests are not retried; transient
connection and discovery errors can be retried within the deadline.

After the check, the experiment remains up for `duration` seconds, saves logs
for Storage, verifiers, the requester, and Mix init containers, then cleans up.
Log filenames include the container name, for example
`storage-nodes-1.storage-verifier.log`.

Mix setup follows `logos-storage-nim/tests/integration/nat/node-entrypoint.sh`.
After the bootstrap is ready, the experiment starts `storage-mix` with
`--mix-enabled`. Each relay generates its own identity under `/data` and can
forward traffic with an empty local pool. Before each ordinary pod starts,
its `prepare-mix` init container queries every relay's
`/api/storage/v1/debug/info` through headless service DNS, waiting up to
`startup_timeout` for valid advertised addresses and public keys.
It builds a version-1 pool with `peerId`, plain IPv4/TCP `multiAddr`,
`mixPubKey`, and `libp2pPubKey`, saving relay SPRs separately.
Duplicate identities or addresses fail setup. `num_mix_nodes` must be at least
four, following the upstream example.

Scripts are mounted from `storage-mix-scripts`, a ConfigMap included in dry runs.
The public pool and SPRs live in each client's `emptyDir`. Storage starts with
`--mix-enabled`, `--mix-pool=/mix-config/pool.json`, and one
`--dht-mix-proxy=<spr>` per relay. The wrapper retains the original Docker
entrypoint and its `BOOTSTRAP_NODE_URL` SPR discovery.
Storage loads the pool once; replacing relay pods requires recreating ordinary
pods to collect their new addresses and identities.

Set `image.repo` and `image.tag` to a published upstream Storage image supporting
`--listen-ip`, `--listen-port`, the Mix flags, public
Mix keys in the debug API, and the network streaming endpoint.
The image must retain `/docker-entrypoint.sh` and include Bash, curl, and jq,
as the upstream Ubuntu image does.
Storage listens on TCP `2345` (libp2p/DHT), `8080` (REST), and
`8008` (metrics), advertising its pod IP with `STORAGE_NAT=extip:<pod-ip>`.
Storage data and identities use a per-pod `emptyDir` at `/data`; they survive
container restarts and are removed with the pod.
The cluster must allow pod-to-pod traffic, including verifier port 8646, and
service DNS. Metrics are exposed without configuring Prometheus scraping.

Use an existing empty namespace. The runner's dry run validates manifests against
the cluster and therefore requires cluster access:

```shell
python ./deployment.py -vv --config ~/.kube/config \
  --values deployment-utilities/experiment_scripts/logos-storage/startup.yaml \
  logos-storage --namespace logos-storage --dry-run
```

Remove `--dry-run` to run. Use `--out-folder` before the experiment name to
choose the output directory. To inspect receiver-side verification during a run:

```shell
kubectl -n logos-storage logs storage-nodes-1 -c storage-verifier
kubectl -n logos-storage logs storage-nodes-1 -c prepare-mix
```

# Requirements
- [helm](https://helm.sh/docs/intro/install/) should be installed and in $PATH.
  The python code utilizes `helm` in a subprocess to generate the deployment yamls.
- `pip install -r requirements.txt`

# Pitfalls

> ⚠️ **Warning**
>
> Make sure you do not create a python virtual in this folder.
> `make format` and the `registry.py` scan will raise errors if you do.

# Structure
Essentially, this script consists of several parts:
- `deployments/core/k8s_*.py` - Utilities for interacting with kubernetes
                                (rollout, cleanup, apply, object conversion, config).
- `utils/` - Generic helpers reusable across the repo (dict, time, yaml, helm, cli).
- `deployment.py` - Parses common parameters, does a small amount of setup, and selects experiment type.
- `deployments/` - Contains experiments and helm template info

## Experiments

Experiments are gathered by `registry.py`,
which scans files looking for the `@experiment(...)` decorator.

Each experiment should contain the following functions:
###  add_parser

- def add_parser(subparsers)

- Called in `deployment` to add subparsers for CLI arguments.

### run
- async def run(
        self,
        api_client: ApiClient,
        args: argparse.Namespace,
        values_yaml: Optional[yaml.YAMLObject]
    )

-  Called in `deployment.py/run_experiment` with `args` and `values_yaml`
   from CLI args and `api_client` created with the kubeconfig value from `--config`.

> 💡 **Tip**
>
> The best way to make your own experiment is to copy an existing experiment and modifying it. For example, if you want to make a new test using Waku, start with `deployment/waku/experiments/regression/`

## Delivery discovery comparisons

Both scenarios run discv5 and service discovery in separate networks, using a
1,000-connection cap and the same Delivery image in both arms.

- [`discovery`](experiments/discovery/README.md) keeps one target in each mesh through
  a 20-minute warmup, then runs 30 sequential fresh searchers per backend. Each searcher
  stops on discovery or after two minutes. Success curves separate target-ID sightings
  from verified service-advertisement lookup results.
- [`discovery-population`](experiments/discovery_population/README.md) keeps the
  bootstrap and observes every ordinary resident from its own discovery startup.
  Per-node curves, percentile bands and heatmaps show how peer counts evolve across
  the population over 40 minutes. Its default values use 500 observed residents per arm.

```shell
uv run deployment.py --values src/deployments/experiments/discovery/values.yaml discovery --namespace discovery-comparison
uv run deployment.py --values src/deployments/experiments/discovery_population/values.yaml discovery-population --namespace discovery-population
```

Run the two scenarios separately. Both main values files use
`albertodst/logos-delivery:v0.41.0-discovery-zero-params`, retaining the two zero
admission parameters. Build/push this image before a cluster run; see the
[image recipe](../../deployment-utilities/docker_utilities/logos-delivery/README.md).
