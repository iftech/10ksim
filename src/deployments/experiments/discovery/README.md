# Targeted discovery

How quickly can a fresh node find one specific provider on an established
network? The experiment compares discv5 with service discovery on two isolated
networks running at the same time. Each network keeps one target and replaces
only the searcher between rounds.

## Run

From the repository root with access to the Kubernetes cluster, run

```sh
uv run deployment.py --values src/deployments/experiments/discovery/values.yaml \
  discovery --namespace discovery-comparison
```

Use a dedicated namespace and one active run at a time. Setup creates the
namespace if needed and clears leftovers from an interrupted discovery run.
Cleanup retains the namespace. The runner's `--dry-run` still requires cluster
access and an existing namespace for Kubernetes validation.

The default image is `albertodst/logos-delivery:v0.41.0-discovery-zero-params`.
It sets `SAFETY_PARAM` and `IP_SIM_COEFF` to zero. To use standard admission
settings, select `values-default-admission.yaml` with the corresponding
`v0.41.0-discovery-original` image available to the cluster. Both use a
1,000-connection limit and inherit Delivery's default transport settings.

## Default sequence

1. Start one bootstrap and 500 background nodes per network. Wait two minutes
   after the background nodes are ready. Verify the identities, remove both
   bootstraps and wait for their pods to disappear.
2. Start one target per network through a randomly selected background node.
   On the service network the target advertises `/logos/delivery/discovery-target/1.0.0`.
   Ordinary nodes advertise `/logos/delivery`.
3. Warm up both networks for 20 minutes while watching for registration.
   Require at least one current acceptance from a known remote background node.
   Each registration check allows up to one hour. Before every round, wait
   for enough distinct registrars whose 900-second adverts will outlast
   the full search window. For a 120-second window, each acceptance must
   be less than 780 seconds old. If deployment consumes that margin, the
   service trial is invalid. The search window must be shorter than 900 seconds.
4. Start two fresh searchers together, one per network, with a matching
   background node ordinal. With multiple residents the searcher and target
   use different entry points. The searcher receives only its entry point.
   The controller uses the target identity to verify results.
5. Stop each search independently on success or after 120 seconds. Check that
   both searchers are gone before starting the next round. Repeat for 30 rounds.

The random seed controls the entry points. Rounds share a mesh, a target and
network caches, so their results are correlated. The warmup and registration
wait are excluded from search latency.

## What counts as success

| Backend | Discovery goal |
| --- | --- |
| discv5 | The target's exact peer ID appears in the searcher's peer store, regardless of origin tag. |
| Service discovery | A native service lookup event identifies both the target peer and the requested service. |

The clock starts at each searcher's native discovery startup event. The controller
polls `/admin/v1/peers` every second. A sighting gives the first **observed** time
and can lag the actual discovery. A service lookup uses its native log timestamp.
The discv5 baseline measures finding an identity. It does not verify a service.

Each trial records `polling_started_seconds`, the interval from the searcher's
startup timestamp to the controller starting its poll loop. It includes startup
and log collection delays. After polling, the controller runs `date` in the
searcher's evidence container and estimates `clock_offset_seconds` as the
controller's request midpoint minus the pod time. A positive offset inflates
peer-store latencies. Half of `clock_round_trip_seconds` gives the timing
uncertainty for that sample, assuming stable clocks. Latencies remain unadjusted.
If the cluster denies `pods/exec` or the time sample fails, the offset is blank
in `pair_results.csv` and `trial.json` records `clock_offset_error`.

The [evidence wrapper](../../waku/discovery/scripts/evidence_wrapper.sh) runs in
target and searcher containers. The builder embeds it in the pod command and
passes the original Delivery command as arguments. It forwards node logs and
copies selected JSON events into a shared volume. A sidecar streams those events
separately so busy node logs can rotate without losing startup or lookup evidence.
Both containers use the same Delivery image.

## Results

Open `src/deployments/experiments/out/<run>/analysis_data/`.

| File | Meaning |
| --- | --- |
| `discovery_goal.png` | Fraction of eligible searchers that reached each backend's goal over time. |
| `target_peer.png` | First peer-store sighting on either network, including incidental sightings. |
| `service_lookup.png` | Verified service lookup hits on the service network. |
| `pair_latencies.png` | Individual rounds with timeouts marked at the deadline. |
| `pair_results.csv` | Times, stop reasons and validity for each searcher. |
| `comparison.csv` | Success rates and latency summaries for each network. |
| `discovery_summary.json` | Per-trial evidence, timing, paired comparisons and aggregate counts. |

Check the valid and unavailable counts alongside the medians. A timeout means
the goal was unobserved by the deadline. An early service success can leave the
peer-store sighting unavailable. Missing evidence, changed identities and
restarts can invalidate observations. Latency percentiles include successes only.

The run folder also retains `ground_truth.json`, `setup_logs/` and
`trials/<round>/<backend>/` for offline analysis. Use `capture_debug_logs: true`
to include main-container and entry-point logs for connectivity diagnostics.

## Searcher resource use

Once the timed search ends, the runner reads the searcher's `/metrics` once.
CPU seconds and message bytes include process startup. RSS is memory at the
time of the read. Check `snapshot_seconds` when comparing short searches.

Post-run analysis also queries cAdvisor for the `waku` container's CPU and
non-loopback pod traffic from discovery start to success or timeout. This
includes REST traffic. Set `metrics_url: ""` to skip network queries during
offline analysis. The default `metrics_step_seconds` is 15. Short searches
may yield fewer than two readings. Those deltas and counter resets are
reported as unavailable.

`analysis_data/comparison.csv` shows medians, contributing trial counts and
sampled durations. `discovery_summary.json` retains each query, its samples
and the final process snapshot. The [population report](../discovery_population/README.md)
explains how the protocol byte counters differ.
