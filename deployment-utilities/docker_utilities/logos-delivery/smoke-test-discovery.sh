#!/usr/bin/env bash
set -euo pipefail

image=${1:-albertodst/logos-delivery:v0.41.0-discovery-zero-params}
artifacts=$(mktemp -d "${TMPDIR:-/tmp}/logos-discovery-smoke.XXXXXX")
prefix="logos-discovery-$(basename "$artifacts" | tr '[:upper:]' '[:lower:]')"
rare_service=/logos/delivery/discovery-target/1.0.0
background_nodes=${BACKGROUND_NODES:-8}
minimum_registrars=${MIN_REMOTE_REGISTRARS:-1}
if ((background_nodes < 2 || minimum_registrars < 1)); then
  printf 'Require at least two background nodes and one registrar.\n' >&2
  exit 1
fi
if ((minimum_registrars > background_nodes)); then
  minimum_registrars=$background_nodes
fi
background_roles=(ordinary second)
for ((i=2; i<background_nodes; i++)); do
  background_roles+=("resident-$i")
done

cleanup() {
  for role in probe provider "${background_roles[@]}" seed; do
    if docker inspect "$prefix-$role" > /dev/null 2>&1; then
      docker logs --timestamps "$prefix-$role" > "$artifacts/$role.log" 2>&1 || true
    fi
    docker rm -f "$prefix-$role" > /dev/null 2>&1 || true
  done
  docker network rm "$prefix" > /dev/null 2>&1 || true
  printf 'Smoke-test artifacts: %s\n' "$artifacts"
}
trap cleanup EXIT

flags=(
  --entry-layer=kernel --cluster-id=0 --num-shards-in-network=1 --shard=0
  --relay=true --store=false --filter=false --lightpush=false --rln-relay=false
  --mix=false --peer-exchange=false --relay-peer-exchange=false --rendezvous=false
  --plugin-kad-discovery=false --enable-kad-discovery=true --discv5-discovery=false
  --quic-support=false --listen-address=0.0.0.0 --tcp-port=60000
  --rest=true --rest-admin=true --rest-address=0.0.0.0 --rest-port=8645
  --metrics-server=false --log-format=JSON
  --kad-service-lookup-interval=5 --kad-random-lookup-interval=0
)

start_node() {
  local role=$1 advertised=$2 searched=$3 bootstrap=${4:-}
  local args=("${flags[@]}")
  local connections=100 level=DEBUG ratio=50:50
  [ "$role" != seed ] || connections=1000
  [ "$role" != seed ] || ratio=50:50
  [ "$role" != provider ] || level=TRACE
  args+=("--max-connections=$connections" "--relay-service-ratio=$ratio" "--log-level=$level")
  if [ -n "$bootstrap" ]; then
    args+=("--kad-bootstrap-node=$bootstrap")
  fi
  docker run -d --platform linux/amd64 --network "$prefix" --name "$prefix-$role" \
    -e "LOGOS_DISCOVERY_ADVERTISE_SERVICE=$advertised" \
    -e "LOGOS_DISCOVERY_SEARCH_SERVICE=$searched" \
    --entrypoint /bin/sh "$image" -c \
    'exec /usr/bin/logosdeliverynode "--nat=extip:$(hostname -i)" "$@"' \
    node "${args[@]}" > /dev/null
}

wait_for_info() {
  local role=$1 attempt
  for ((attempt=0; attempt<60; attempt++)); do
    if docker exec "$prefix-$role" curl -fsS --max-time 2 \
      http://127.0.0.1:8645/debug/v1/info > "$artifacts/$role.info.json" 2>/dev/null \
      && jq -e '.listenAddresses | length > 0' "$artifacts/$role.info.json" > /dev/null; then
      printf 'REST ready: %s\n' "$role"
      return 0
    fi
    sleep 1
  done
  printf 'Node failed to become ready: %s\n' "$role" >&2
  return 1
}

docker network create "$prefix" > /dev/null
start_node seed /logos/delivery /logos/delivery
wait_for_info seed
bootstrap=$(jq -er \
  '[.listenAddresses[] | select(startswith("/ip4/") and contains("/tcp/60000/p2p/"))][0]' \
  "$artifacts/seed.info.json")
info_files=()
for role in "${background_roles[@]}"; do
  start_node "$role" /logos/delivery /logos/delivery "$bootstrap"
done
for role in "${background_roles[@]}"; do
  wait_for_info "$role"
  info_files+=("$artifacts/$role.info.json")
done
jq -s '.' "${info_files[@]}" > "$artifacts/residents.json"
sleep "${WARMUP_SECONDS:-120}"
docker logs --timestamps "$prefix-seed" > "$artifacts/seed.log" 2>&1
docker stop --time 15 "$prefix-seed" > /dev/null
docker rm "$prefix-seed" > /dev/null
printf 'Bootstrap removed before target deployment.\n'
target_entry=$(jq -er '.listenAddresses[0]' "$artifacts/ordinary.info.json")
search_entry=$(jq -er '.listenAddresses[0]' "$artifacts/second.info.json")
start_node provider "$rare_service" /logos/delivery "$target_entry"
wait_for_info provider
provider_id=$(jq -er '.listenAddresses[0] | split("/p2p/")[1]' "$artifacts/provider.info.json")

registered=false
printf 'Waiting for natural admission and maintenance (up to %ss).\n' "${REGISTRATION_WAIT_SECONDS:-3600}"
for ((attempt=0; attempt<${REGISTRATION_WAIT_SECONDS:-3600}; attempt++)); do
  docker logs --timestamps "$prefix-provider" > "$artifacts/provider.log" 2>&1
  # Exact service hash, with a remote registrar (never the provider itself).
  if jq -R -s -e --arg service "$rare_service" --argjson required "$minimum_registrars" \
    --slurpfile residents "$artifacts/residents.json" '
    def matches($logged; $full):
      if $logged == $full then true
      elif ($logged | type) == "string" then
        ($logged | split("...")) as $parts |
        (($parts | length) == 2 and ($full | startswith($parts[0]) and endswith($parts[1])))
      else false end;
    split("\n") | map(sub("^[^ ]+ "; "") | fromjson?) as $events |
    [$events[] | select((.msg == "Added provided service" or .msg == "Provided service advert stored")
        and .service == $service) | .serviceId] as $hashes |
    $residents[0] | map(.listenAddresses[0] | split("/p2p/")[1]) as $ids |
    [$events[] | select(.msg == "Advert accepted"
        and (.serviceId as $hash | ($hashes | index($hash)) != null)
      ) | .registrar as $reg | $ids[] | select(matches($reg; .))] |
    unique | length >= $required
  ' "$artifacts/provider.log" > /dev/null; then
    registered=true
    break
  fi
  sleep 1
done
if [ "$registered" != true ]; then
  printf 'The provider has fewer than %s confirmed remote registrations.\n' "$minimum_registrars" >&2
  exit 1
fi
printf 'Custom service registered on at least %s remote background nodes.\n' "$minimum_registrars"
start_node probe "" "$rare_service" "$search_entry"
wait_for_info probe

found=false
for ((attempt=0; attempt<${SEARCH_WAIT_SECONDS:-600}; attempt++)); do
  docker logs "$prefix-probe" > "$artifacts/probe.log" 2>&1
  if jq -R -s -e --arg peer "$provider_id" --arg service "$rare_service" '
    split("\n") | map(fromjson?) |
    any(.msg == "Peer added via service discovery"
        and .source == "service lookup" and .peerId == $peer
        and (.protocols // [] | index($service)) != null)
    and any(.msg == "Service lookup complete" and .service == $service and .found == 1)
  ' "$artifacts/probe.log" > /dev/null; then
    docker exec "$prefix-probe" curl -fsS --max-time 2 \
      http://127.0.0.1:8645/admin/v1/peers > "$artifacts/probe.peers.json"
    if jq -e --arg peer "$provider_id" \
      'any(.multiaddr | endswith("/p2p/" + $peer))' "$artifacts/probe.peers.json" > /dev/null; then
      found=true
      break
    fi
  fi
  sleep 1
done
if [ "$found" != true ]; then
  printf 'The service lookup did not return the designated provider.\n' >&2
  exit 1
fi
if ! docker logs "$prefix-probe" 2>/dev/null | jq -R -s -e '
  split("\n") | map(fromjson?) |
  any(.msg == "Relay peer connections"
      and ((.inRelayConns // "") | endswith("/34"))
      and ((.outRelayConns // "") | endswith("/16"))
      and ((.totalConnections // "") | endswith("/100")))
' > /dev/null; then
  printf 'The runtime relay budget does not match the original 50 peers.\n' >&2
  exit 1
fi
if jq -R -s -e 'split("\n") | map(fromjson?) |
  any(.msg == "advertising this node on the delivery network")' \
  "$artifacts/probe.log" > /dev/null; then
  printf 'The search-only probe unexpectedly advertised a service.\n' >&2
  exit 1
fi
printf 'PASS: query for %s returned its sole provider %s.\n' "$rare_service" "$provider_id"
