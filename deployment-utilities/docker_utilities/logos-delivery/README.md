# Delivery discovery experiment images

`Dockerfile` adds jq to the upstream rc.3 runtime.

`Dockerfile.discovery` rebuilds **v0.41.0**, commit `2a76fd0f659c8b17eac5deb3f2c093ab817ed99b`
with nim-libp2p pinned to `1854b73740def63d806e081273ab70a92aac8b85`. This pin
contains merged fixes [#3108](https://github.com/iftech/nim-libp2p/pull/3108)
and [#3127](https://github.com/iftech/nim-libp2p/pull/3127). The image retains the
application-level service-name adapter, curl, jq, and TRACE logging.
The experiment's evidence reader accepts both the older `Added provided service`
event and v0.41.0's `Provided service advert stored` event to match the service name
to native remote registration confirmations. This changes observation only.
It supports two explicitly named admission parameter variants:

| Build argument `DISCOVERY_PARAMETERS` | Safety parameter | IP similarity coefficient | Image tag suffix |
| --- | ---: | ---: | --- |
| `original` (build default) | `1e-7` | `1.0` | `discovery-original` |
| `zero` | `0.0` | `0.0` | `discovery-zero-params` |

The zero variant applies `discovery-zero-parameters.patch`, which changes exactly two
constant defaults in nim-libp2p's `service_discovery/types.nim`. It preserves the
original waiting-time formula, previous service/IP waiting bounds, cache expiry,
signature validation, advertisement placement, startup ordering, ten-minute maintenance
schedule, lookup logic, and peer management. There is no unconditional admission bypass.

This is a parameter-tuned lookup experiment. Zero values remove the safety and IP
similarity contributions to admission delay; service popularity and previous waiting
bounds can still delay acceptance. Registration still must be confirmed by a remote
mesh node before searchers start. Zero parameters do not guarantee wider advertisement
placement or successful discovery.

Build the faster admission variant used by `discovery/values.yaml` from this directory:

```sh
docker build --platform linux/amd64 -f Dockerfile.discovery \
  --build-arg DISCOVERY_PARAMETERS=zero \
  -t albertodst/logos-delivery:v0.41.0-discovery-zero-params .
```

Build the upstream-default admission variant used by `values-default-admission.yaml`:

```sh
docker build --platform linux/amd64 -f Dockerfile.discovery \
  -t albertodst/logos-delivery:v0.41.0-discovery-original .
```

The build runs the self-advertisement and admission-parameter tests. The latter verify
both parameter values and that service popularity, previous service/IP bounds, and
explicit safety terms still affect waiting. It checks six unchanged discovery and
peer-manager files against upstream Git blob hashes, including the discoverer, and
checks `types.nim` against the exact hash for the selected variant.

The pinned rc.3 Debian base supplies runtime libraries and build tools; the node
binary is rebuilt from the exact v0.41.0 commit above. The previous rc.3 recipe is
retained as `Dockerfile.discovery-v0.40.0-rc.3` for historical reproduction. Use a
clean dependency stage when moving between releases: v0.41.0 audits the installed
packages against its lockfile and rejects leftover packages from older builds.
Runtime provenance is saved at:

- `/usr/local/share/logos-delivery/discovery-source.sha256`
- `/usr/local/share/logos-delivery/discovery-parameters.json`

The image label `dev.10ksim.discovery.variant` also identifies the selected parameters.
OCI labels record the Delivery source commit/version, and
`dev.10ksim.discovery.libp2p-revision` records the dependency commit.

The custom service is a synthetic discovery namespace for the existing Delivery relay
service. It does not implement a new application protocol or enable Store. The image
is a rebuild with a service-name adapter, rather than a byte-identical upstream binary.
The image defaults to advertising and searching for
`/logos/delivery/discovery-target/1.0.0`; the experiment configures each role explicitly:

| Role | `LOGOS_DISCOVERY_ADVERTISE_SERVICE` | `LOGOS_DISCOVERY_SEARCH_SERVICE` |
| --- | --- | --- |
| Bootstrap and background residents | `/logos/delivery` | `/logos/delivery` |
| Target | `/logos/delivery/discovery-target/1.0.0` | `/logos/delivery` |
| Searcher | empty string | `/logos/delivery/discovery-target/1.0.0` |

An explicit empty value disables that role; omitting a variable uses the image default.
The target enables relay so it serves an actual capability. Discv5 ignores these names.
Random Kademlia lookups remain disabled in the experiment.

The experiments use a 1,000-connection cap and upstream v0.41.0's resulting relay target
of 500 peers (334 incoming, 166 outgoing). Its constructor ignores the explicit budgets
computed by the node builder. Both variants preserve that behavior. The small standalone
smoke check below still uses a 100-connection cap and a relay target of 50.

Run the local integration check after building (Docker and host jq required):

```sh
bash smoke-test-discovery.sh
# To check the upstream-default admission image instead:
bash smoke-test-discovery.sh albertodst/logos-delivery:v0.41.0-discovery-original
```

It creates a temporary bootstrap and eight background residents, waits 120 seconds,
removes the bootstrap, starts the target through one resident, waits for remote
acceptance, and starts a searcher through another resident. It checks an exact custom
service lookup returning the target, its peer-store entry, the original relay budget,
and the searcher's disabled advertisement. A bounded failure is retained as evidence.

Containers and the network are removed on exit; logs remain in the printed artifact
directory. Adjust `BACKGROUND_NODES`, `WARMUP_SECONDS`, `REGISTRATION_WAIT_SECONDS`
(default 3600), `MIN_REMOTE_REGISTRARS` (default 1), or `SEARCH_WAIT_SECONDS`
(default 600) when needed. This is a functionality check, not the 500-node benchmark.

Publish the local image before running the main values file on Kubernetes:

```sh
docker push albertodst/logos-delivery:v0.41.0-discovery-zero-params
```

The previous `discovery-lab.2` image changes startup and placement behavior. Its candidate
patches remain under `experimental/` for separate review; this Dockerfile never applies
them. The zero-parameter variant only tunes the two defaults documented above.

See the [experiment documentation](../../../src/deployments/experiments/discovery/README.md)
for the lifecycle, provider-ID measurement, and separate service-lookup evidence.
