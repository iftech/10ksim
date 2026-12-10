# Delivery target/searcher comparison

`discovery` runs two separate networks at once: discv5 and service discovery. Each
has **500 background nodes and one persistent target**. The targets remain present
through a **20-minute warmup**, followed by **30 sequential fresh searchers per
backend**. Only searchers are replaced between rounds.

Each matched round starts one searcher in each network. A searcher stops when it
meets its discovery goal, or after **120 seconds** from its native discovery start.
The next round waits for both searchers to finish and their pods to disappear.

The main values file uses
`albertodst/logos-delivery:v0.41.0-discovery-zero-params`. Its approved customizations
select application service names and set the safety/IP admission defaults to zero.
The source is v0.41.0 (`2a76fd0f659c8b17eac5deb3f2c093ab817ed99b`), with
nim-libp2p `1854b73740def63d806e081273ab70a92aac8b85`, including upstream fixes
#3108 and #3127. Its startup, placement, maintenance, lookup and peer-management
logic are preserved.
Build and publish the selected image before launching on Kubernetes; see the
[image recipe](../../../../deployment-utilities/docker_utilities/logos-delivery/README.md).

## Run

From the repository root:

```sh
uv run deployment.py --values src/deployments/experiments/discovery/values.yaml discovery \
  --namespace discovery-comparison
```

`--values` precedes the experiment name. `num_trials` now controls sequential searcher
rounds, rather than concurrent target/searcher pairs. For example, append
`--num-trials 5` for five rounds per backend. Earlier saved runs retain their recorded
trial counts, targets, service names and lifecycle semantics.

Run the [population experiment](../discovery_population/README.md) separately to avoid
contention. The namespace is created if missing and retained after cleanup. Cleanup
uses experiment labels; use one active discovery run per namespace.

## Lifecycle

1. Deploy one bootstrap and 500 background residents per backend. Wait for REST
   readiness, then allow `bootstrap_warmup_seconds: 120` for initial stabilization.
2. Archive and remove both bootstraps; verify their pods disappeared.
3. Choose reproducible random resident entry points using `random_seed`. Both arms
   use matching resident ordinals. Searcher entries differ from the target entry when
   at least two background nodes are available. No searcher receives the target ID or
   address in its configuration.
4. Deploy one target in each network. The service target alone advertises
   `/logos/delivery/discovery-target/1.0.0`; ordinary service nodes advertise
   `/logos/delivery`. Discv5 does not advertise or request service names.
5. Keep the mesh and targets running for `warmup_seconds: 1200`. Concurrently, require
   native evidence that the service target's advertisement was accepted at at least
   `min_remote_registrars: 1` known remote background node. Self-registration does not
   qualify. If admission takes longer than warmup, wait for admission too.
6. Recheck mesh and target identities, images, addresses and restart counts. Before
   every search round, check native evidence of an **unexpired** remote registration.
   Advertisements last 900 seconds, so the first acceptance alone cannot establish
   availability after a 20-minute warmup. The original implementation must refresh it
   naturally; the experiment does not trigger registration or change the protocol.
7. Deploy one fresh searcher per backend, concurrently. Each uses a new single-node
   StatefulSet and process with no persistent peer store. The service searcher advertises
   nothing and requests the persistent target's rare service.
8. Observe until the goal is met or `duration_seconds: 120` elapses. Save native evidence
   and peer-store samples, delete the finished searcher, and verify both pods are gone
   before the next round. The mesh and target continue running.
9. After all 30 rounds, recheck shared resident stability, archive target evidence, and
   clean up the targets and meshes. Cleanup also runs on failure or cancellation.

The two-minute initial stabilization is additional to the 20-minute target-present
warmup. Default search windows total **at most 60 minutes** because both backends run
in parallel within each round. With warmup, allow roughly **82 minutes plus deployment,
registration checks, pod deletion, analysis and cleanup** if every round times out.
Early successes shorten search windows. Slow registration can extend preparation;
`registration_timeout: 3600` bounds each admission/freshness wait separately.

At peak, after bootstrap removal, there are **1,004 pods**: 500 backgrounds + one target
+ one searcher in each arm. Across all phases, the default creates 66 StatefulSets
(two bootstrap, two mesh, two target, 60 searcher), plus two headless Services. Targets
and searchers have a small evidence helper container; backgrounds and bootstraps keep
one container each.

A shared mesh/target identity, restart, image or address change invalidates that backend's
observations. Ordinary ENR updates alone do not. Searcher failures invalidate their own
observation; a cleanup failure prevents the next round from adding another searcher.
Fresh searcher identities are checked against all residents and prior searchers.

## What counts as finding the target

- **Discv5:** the target's full peer ID appears in `/admin/v1/peers`, regardless of its
  origin tag or whether a connection is established. This measures provider-ID discovery;
  it excludes identifying or validating the service provided by that peer.
- **Service discovery:** a native `Peer added via service discovery` event names the exact
  target ID and requested rare service, with `source: service lookup`. An incidental
  peer-store sighting does not stop a service searcher. The peer-store sighting time is
  also retained as a separate outcome.

`stop_when_found: true` enables early stopping. Set it to false to retain every searcher
for the full observation window. Detection can lag the native event by the two-second
log polling interval and a final REST read; the saved service latency uses the native
event time. Discv5 latency uses the first successful peer-store observation. Both clocks
start at their searcher's native discovery-start event, not pod creation or readiness.

The global connection cap remains 1,000 for every role. Upstream Delivery allocates half to
its relay target: 500 peers (334 incoming and 166 outgoing); these are targets rather
than reserved slots. The original admission formula, popularity contribution, prior
bounds, signatures, TTL and ten-minute maintenance remain active. Zero safety/IP
parameters do not guarantee immediate registration. For upstream admission defaults,
use `values-default-admission.yaml` with the `discovery-original` image variant;
build and publish that variant first.

## Observation and evidence

REST sampling requests run once per second per searcher. API operations share a
16-request concurrency limit; the dedicated transport disables hidden SDK retries.
Transient failures are recorded as failed polls, not zero peers. An observation with
no successful peer-store sample is invalid.

A local stdout wrapper copies selected native JSON startup, advertisement and lookup
events into a pod-local journal before forwarding the full output. The small
`discovery-evidence` helper replays this journal, preserving early events even if the
main container's TRACE logs rotate. It uses the same image, with a 5m CPU/16Mi memory
request and a 100m CPU/64Mi limit. Target controller observers stop after preparation;
the local journal continues capturing renewals, which freshness checks read each round.
Searcher observers read the journal every two seconds.

Native evidence uses the JSON `ts` field. Historical CRI-prefixed artifacts retain their
original timestamps. Actual REST gaps and timestamps remain available; exact one-second
precision is not assumed. Set `capture_debug_logs: true` to additionally archive main
container and entry-node transport/connection diagnostics. Its default is false so large
TRACE snapshots do not delay searcher deletion; missing diagnostics are unavailable.

## Results

- `discovery_goal.png`: fraction of eligible searchers meeting their backend's goal:
  provider ID for discv5, verified service lookup for service discovery. With 30 eligible
  searchers, one success adds about 3.33%. The two definitions are stated above.
- `target_peer.png`: fraction learning the target's full ID through any origin. This
  common peer-store measurement can include incidental service-arm sightings.
- `service_lookup.png`: fraction of service searchers with the exact native lookup proof.
  Discv5 has no corresponding service query.
- `pair_latencies.png`: individual search-round results for provider-ID sightings and
  verified service lookup. Crosses at 120 seconds are timeouts, not discovery times.
- `pair_results.csv`: one row per round/backend, including persistent target ID/service,
  entry point, target age, outcome, actual observed duration, stop reason, validity and
  availability. A verified lookup without a successful final peer-store sighting makes
  the peer-store measurement unavailable; it does not invent a 120-second failure.
- `comparison.csv` and `discovery_summary.json`: success rates at 30/60/120 seconds,
  successful latency percentiles, native evidence, polling diagnostics and optional
  resource measurements. Historical five/ten-minute checkpoints remain supported.

All eligible valid observations, including timeouts, remain in success-curve denominators.
Invalid or unavailable measurements are counted separately. Medians and percentiles
refer only to successes, so read them with success/timeout counts. Paired latency deltas
continue to compare the sampled provider-ID times in both arms. Resource queries stop
at each searcher's actual observation end and can be unavailable for very short runs
with fewer than two metric scrapes. Counters include all searcher activity and REST
traffic; they do not isolate protocol bytes. Set `metrics_url: ""` to disable queries.

`coverage.png` is not produced by this scenario. Use the population experiment for
network-wide discovery trajectories. Historical coverage fields remain in JSON/CSV for
compatibility; saved output folders are not rewritten by these changes.

The 30 rounds reuse the same mesh and target. Network caches and records of prior
searchers persist. These are **correlated repeated searches on a mature network**,
not 30 independent network repetitions. Target age increases through the rounds;
repeat complete runs with different seeds to assess variation between networks.

Raw data lives in `ground_truth.json`, `setup_logs/`, and
`trials/<round>/<backend>/{trial.json,samples.jsonl,evidence.log,probe.log}`. Optional
`probe_debug.log` and `entry_point.log` contain transport diagnostics. Ground truth
maps every round to the same persistent target per backend and records registration
freshness before that round. Historical multi-target and single-searcher runs remain
readable. No external log collector is required.

`--dry-run` renders manifests without waits or observations. The runner's Kubernetes
dry-run validation still needs namespace/cluster access; automated lifecycle tests
use deployment mocks for offline verification.
