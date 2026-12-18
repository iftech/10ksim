# Discovery across every resident

How quickly does each node learn about the rest of its network? This experiment
starts two isolated networks together, one using discv5 and one using service
discovery. Each has one bootstrap and 500 ordinary nodes called residents.
Both bootstraps remain online. Every resident observes its own peer store.

## Run

From the repository root with access to the Kubernetes cluster, run

```sh
uv run deployment.py --values src/deployments/experiments/discovery_population/values.yaml \
  discovery-population --namespace discovery-population
```

Use one population run per namespace. Setup creates the namespace if missing and
removes leftover resources belonging to this experiment. Cleanup keeps the namespace.
The default deployment creates two headless Services and four StatefulSets for
1,002 pods in total. The runner's `--dry-run` still requires cluster access and
an existing namespace for Kubernetes validation.

The default image is `albertodst/logos-delivery:v0.41.0-discovery-zero-params`.
It sets `SAFETY_PARAM` and `IP_SIM_COEFF` to zero. To use the standard admission
settings, select `values-default-admission.yaml` with the corresponding
`v0.41.0-discovery-original` image available to the cluster. Both networks use
a 1,000-connection limit and inherit Delivery's QUIC default. Service discovery
nodes advertise and search for `/logos/delivery`.

## Measurement

1. Deploy both bootstraps and read their identities. Seed discv5 with its own
   bootstrap ENR and service discovery with its own bootstrap multiaddress.
2. Start the residents without a warmup. Each node's clock starts at its native
   discovery startup event. Earlier residents can see a smaller network forming.
3. Poll each local `/admin/v1/peers` endpoint every 10 seconds for 40 minutes.
   Each resident counts the other 499 residents in its own network. Multiple
   addresses for one peer count once. Self, bootstrap and external IDs are excluded.
4. Collect each resident's observations and verify identities, pod UIDs, image
   digests and restart counts. An ENR refresh alone is allowed.

Two scripts run inside the pods. [node_wrapper.sh](../../waku/discovery/scripts/node_wrapper.sh)
preserves the first discovery timestamp before logs rotate and forwards node logs.
[sampler.sh](../../waku/discovery/scripts/sampler.sh) records peer changes locally
and exports one compressed result through the sampler log. This avoids sending
1,000 REST polls through the Kubernetes API every interval.

During sampling, `1/2 Ready` and zero exported results are expected. The sampler
becomes ready after exporting. The controller checks pod status every five seconds
and downloads up to 32 exports concurrently. Allow extra time for scheduling,
collection and cleanup. Stopping early loses observations still held in pods.

## Read the results

Look under `src/deployments/experiments/out/<run>/analysis_data/`.
Lines show the median across residents and bands show the 10th to 90th percentiles.
Residents share a network, so the band describes node variation within one run.

| Figure | Meaning |
| --- | --- |
| `discovered_peers.png` | Distinct other residents seen at least once, including peers later removed. |
| `coverage.png` | Cumulative discoveries divided by the number of other residents. |
| `known_peers.png` | Residents currently in the peer store. |
| `connected_peers.png` | Residents currently connected. |
| `discovery_origin.png` | Residents ever observed with the matching `Discv5` or `Kademlia` origin tag. |
| `per_node_discv5.png`, `per_node_service.png` | One row per resident, colored by cumulative coverage. Grey indicates unavailable data. |

Peer-store origin tags may change or be unknown. A sighting alone cannot establish
that an advertisement lookup found a peer. Polling can miss short-lived entries.

Check `comparison_valid` in `population_summary.json` before comparing networks.
Missing identities, unstable nodes or missing final readings can invalidate the
comparison. Failed polls and readings older than 1.5 polling intervals leave gaps.
The summary includes final distributions and times to reach 50%, 90% and 100%.
Threshold medians only include residents that reached the threshold.

The three CSVs contain individual polls (`population_counts.csv`), per-node
summaries (`population_nodes.csv`) and time bins with contributing node counts
(`population_curves.csv`). The run folder retains `ground_truth.json`,
`nodes/` and `samples/` for offline analysis.

## Resource use and peer diagnostics

Each resident's sampler reads the local `/metrics` endpoint and non-loopback
interface counters from `/proc/net/dev` alongside each peer poll. Only valid
observers contribute to the resource summaries in `analysis_data/`.

- `resources.png` shows median CPU cores, resident memory and whole-pod traffic.
  It also shows the summed registrar advertisement expiry rate and the number
  of polls containing rejected entries or addresses with just a peer ID.
- `protocol_bandwidth.png` shows median rates by protocol. Discv5 counts UDP
  payloads. Kademlia and service discovery count encoded messages. The service
  receive counter covers replies only.
- `outgoing_bandwidth.png` compares mean outgoing rates. Kademlia and service
  bytes are added only when both counters cover the same interval. Resets
  and gaps longer than 1.5 polling intervals are excluded from these rates.
- `population_summary.json` includes the timeline and sample counts.
  `<backend>_peer_diagnostics.jsonl` records anomalous or failed polls with
  examples, removed peer counts and nearby counter changes, including
  registrations, lookups and expiries when available.

To investigate minutes 15–30, filter the diagnostics by `elapsed_seconds`
from 900 to 1800. An advertisement expiry and an unusable peer address can
coincide. These counters alone cannot establish why the address disappeared.
