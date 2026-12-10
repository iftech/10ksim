# Discovery across every resident

`discovery-population` observes every node in two independent networks, one using
discv5 and one using service discovery. Each arm has one bootstrap and 500 ordinary
residents by default. There is no target or special searcher. Every service-discovery
resident advertises and searches for `/logos/delivery`.

This complements the [target/searcher experiment](../discovery/README.md), which tests
finding a particular peer and separately verifies a rare-service advertisement lookup.
The population experiment measures how broadly peers become known across a network.
Peer-store sightings can come from startup DHT activity and connections; they do not
by themselves demonstrate successful service-advertisement lookup.

## Run

From the repository root, using the existing zero-parameter image:

```sh
uv run deployment.py --values src/deployments/experiments/discovery_population/values.yaml \
  discovery-population --namespace discovery-population
```

The main values file uses `v0.41.0-discovery-zero-params`, built from Delivery
`2a76fd0f659c8b17eac5deb3f2c093ab817ed99b` with nim-libp2p
`1854b73740def63d806e081273ab70a92aac8b85` (upstream fixes #3108/#3127), with only the safety
and IP-similarity admission defaults set to zero. The protocol's startup, advertisement
placement, maintenance, and lookup logic are unchanged. For upstream admission defaults,
build/publish the `discovery-original` image variant and select
`discovery_population/values-default-admission.yaml` instead.

Both this experiment and the target/searcher experiment now use a global connection
cap of 1,000. Upstream Delivery allocates half that budget to its relay target: 500 peers
(334 incoming and 166 outgoing). The constructor's original behavior is preserved.
Image rebuilding is not needed for the connection-cap change.

The two arms run together. Run the target/searcher and population scenarios separately
for interpretable comparisons. Separate namespace/resource labels ensure cleanup for
one scenario does not delete the other. Use one active population run per namespace.

## Lifecycle and sampling

1. Create/reuse the namespace and remove only resources labeled
   `app=delivery-discovery-population` from a previous interrupted run.
2. Deploy a bootstrap for each backend, record its identity, and seed each arm only
   from its own bootstrap.
3. Deploy both resident StatefulSets with a local sampler beside every Delivery node,
   without waiting for the entire population to become ready.
4. Each sampler retrieves its local REST identity and captures the native JSON
   discovery-start event, then polls `127.0.0.1:8645/admin/v1/peers` until 2,400 seconds
   after that event. A stdout wrapper preserves the start event and forwards native logs;
   it executes the same Delivery binary with the same protocol flags.
5. Record final resident identities, UIDs, restart counts, and image digests; verify
   the bootstrap remained stable. Clean up the experiment and generate analysis.

The bootstrap remains running throughout. There is no warmup before measurement;
waiting two minutes first would hide the startup behavior being measured. Individual
curves align to each resident's own discovery start, so staggered pod scheduling does
not become apparent discovery latency. Late first observations are recorded honestly,
with no invented zero-count starting point or fallback to pod creation time.
Residents start at different times: early observers watch the network grow, while
later observers join a larger existing population. Aligning their clocks does not
give them identical initial conditions. The per-node CSV records the startup offset
from the first resident, and the summary reports the startup spread for each arm.

At the default size this creates four StatefulSets and two headless Services, with
1,002 pods in total. Every one of the 1,000 residents is an observer. Bootstrap nodes
are excluded from the sample population and from peer counts. For each observer,
the maximum count/coverage denominator is the other 499 residents in its own arm.
Self IDs, bootstrap IDs, duplicate multiaddresses, and unknown/outside IDs are excluded.

The requested polling interval is 10 seconds. Sampling happens inside each pod;
peer-store polling does not pass through Rancher. Local requests have a three-second
timeout and no automatic retries. Native UTC start timestamps anchor local monotonic
sample offsets; cluster clocks should be synchronized for cross-node startup spreads.
Actual observation times are recorded, and slow requests skip missed intervals.
Inspect first-observation times, durations, sample counts, and gaps before interpreting
fine timing differences. The sampler uses the existing image, with a 10m CPU/32Mi
memory request and a 250m CPU/128Mi memory limit, equally in both arms.

Each sampler keeps deltas in an ephemeral pod volume and exports a bounded compressed
result through its own container log **after its full measurement window**. Local
`samples/*.jsonl` files therefore stay empty until the first residents finish their
forty-minute windows. Progress events report running residents and exported results.
The controller lists pod status every five seconds and downloads up to 32 completed
exports concurrently. Transport retries are explicit and do not block local sampling.
The sampler's readiness probe signals export completion, so resident pods normally
show `1/2 Ready` during collection, then `2/2`; the headless services publish not-ready
addresses, so this does not gate discovery connectivity.

Transient failures are retained as error rows. They do not count as zero peers. Failed
polls and readings older than 1.5 polling intervals become gaps in aggregate plots.
Nodes without a native start, with no successful samples, or with identity/restart
changes are invalid. Incomplete/non-unique population inventories and unstable
bootstraps cannot produce a valid full-population comparison.
Ordinary ENR updates alone do not invalidate an observer; peer ID, addresses, pod UID,
images and restart counts must remain stable. Failed or oversized exports are invalid
observations. A manually stopped run is recorded as cancelled; unexported pod-local
samples are lost when cleanup removes the pods.
Final distributions include only nodes with a recent successful observation at the
end of the window. Earlier last-observed counts remain in the per-node CSV but are
not presented as end-of-window results.

## Counts and figures

- `discovered_peers.png`: median number of other resident IDs ever observed, with
  the 10th–90th percentile band across valid, recently sampled residents. This is
  cumulative: evicting a peer does not erase the fact that it was observed earlier.
- `coverage.png`: the same cumulative count as a percentage of the other residents.
- `known_peers.png`: peers currently present in the peer store; this can decrease.
- `connected_peers.png`: resident IDs currently reported as connected.
- `discovery_origin.png`: cumulative resident IDs observed with `Discv5` or `Kademlia`
  origin tags in the corresponding arm. These tags can be overwritten between polls;
  this is an origin-tag observation, not exact native service-lookup evidence.
- `per_node_discv5.png` and `per_node_service.png`: one heatmap row for every resident,
  showing its cumulative coverage over time. Grey cells are unavailable observations.

Bands describe variability across nodes in this network, not statistical confidence
intervals. Nodes in one mesh are correlated observations; they are not independent
experiment repetitions. Use repeated complete runs to assess reproducibility.

## Artifacts

The usual timestamped folder under `src/deployments/experiments/out/` contains:

- `ground_truth.json`: expected population, bootstrap and resident identities, image
  digests/restarts, admission parameters, connection settings, and setup status.
- `nodes/<pod>.json`: each observer's native start, initial/final identity, status,
  successful/failed poll counts, and any failure reason.
- `nodes/<pod>.start.log`: its authentic native JSON discovery-start event (using its
  `ts` field, rather than a controller timestamp).
- `samples/{discv5,service}.jsonl`: peer additions, removals and origin/connectivity
  changes, with pod IDs, request timestamps, and errors. Deltas preserve the observed
  snapshots without repeatedly saving every address/protocol for every node.
- `analysis_data/population_summary.json`: valid/invalid node counts, completeness
  and stability checks, final distributions, and time-to-50/90/100% summaries.
- `analysis_data/population_counts.csv`: actual per-node count observations and errors.
- `analysis_data/population_nodes.csv`: per-node timing, validity and final counts.
- `analysis_data/population_curves.csv`: aggregate time bins, metrics, contributing
  sample counts, medians, percentiles, extrema, and means.
- The PNG figures above, also under `analysis_data/`.

All analysis uses saved data; no metrics backend or log collector is required. Raw
counts remain available for invalid observers but are marked `valid_observer=false`
and excluded from aggregate comparisons. Entirely missing samples are unavailable,
not successful zero-count observations. Short-lived peers between polls can be missed.

`--dry-run` generates the two bootstrap and two resident manifests without observing
or waiting. The existing deployment runner performs Kubernetes dry-run validation,
which still requires an existing namespace and cluster access.

Opt-in local Docker verification uses the existing image and runs the sampler against
controlled HTTP failures and both actual Delivery discovery backends:

```sh
DISCOVERY_DOCKER_TESTS=1 uv run pytest \
  src/deployments/experiments/tests/test_discovery_population_sampler.py -q
```
