# Poll the resident over localhost. Export peer changes once through the sampler log.
# A failed poll never replaces the last good snapshot used to compute deltas.
set -eu
mkdir -p "$OBS_DIR"
printf '{}\n' > "$OBS_DIR/initial.json"
printf '{}\n' > "$OBS_DIR/final.json"
printf '{}\n' > "$OBS_DIR/previous.json"
: > "$OBS_DIR/samples.jsonl"
started_at=''
error=''
mono() { awk '{print $1}' /proc/uptime; }
math() { awk "BEGIN {printf \"%.6f\", ($*)}"; }
fetch() { curl --silent --show-error --fail --connect-timeout 1 --max-time "$OBS_REQUEST_TIMEOUT" "$OBS_URL$1" -o "$2" 2> "$OBS_DIR/curl.error"; }

collect_metrics() {
    : > "$OBS_DIR/metrics.txt"
    if [ -n "${OBS_METRICS_URL:-}" ] && curl -fsS --max-time 1 "$OBS_METRICS_URL" -o "$OBS_DIR/metrics.tmp" 2>/dev/null; then
        awk -v pattern="$OBS_METRIC_PATTERN" '$0 ~ pattern' "$OBS_DIR/metrics.tmp" > "$OBS_DIR/metrics.txt"
    fi
    awk '$1 ~ /:$/ && $1 != "lo:" {rx+=$2; tx+=$10; n++} END {if(n) printf "pod_rx_bytes %.0f\npod_tx_bytes %.0f\n",rx,tx}' /proc/net/dev >> "$OBS_DIR/metrics.txt"
}

parse_peers() {
    jq -ce '
          if type != "array" then error("Expected peer list") else . end |
          reduce .[] as $p ({peers:{}, rejected:0, examples:[], id_only:0};
            if ($p | type) != "object" or ($p.multiaddr | type) != "string"
              or ($p.origin | type) != "string" or ($p.connected | type) != "string"
              or ($p.multiaddr | test("/p2p/[^/*[:space:]]+$") | not) then
              .rejected += 1 |
              if (.examples | length) < 2 then .examples += [($p | tojson | .[:512])] else . end
            else
              if ($p.multiaddr | startswith("/p2p/")) then .id_only += 1 else . end |
              ($p.multiaddr | split("/") | last) as $id |
              .peers[$id] = {origins: ((.peers[$id].origins // []) + [$p.origin] | unique),
                             connected: ((.peers[$id].connected // false) or ($p.connected == "Connected"))}
            end)
        ' "$OBS_DIR/peers.tmp" > "$OBS_DIR/current.json" 2> "$OBS_DIR/parse.error"
}

save_delta() {
    jq -cn --slurpfile prev "$OBS_DIR/previous.json" --slurpfile cur "$OBS_DIR/current.json" '
      ($prev[0].peers // {}) as $p | $cur[0].peers as $c |
      ($cur[0] | del(.peers)) +
      {added: ($c | with_entries(. as $e | select($p | has($e.key) | not))),
       updated: ($c | to_entries | map(. as $e | select(($p | has($e.key)) and $p[$e.key] != $e.value)) | from_entries),
       removed: (($p|keys) - ($c|keys))}' > "$OBS_DIR/delta.json"
    if jq -e '.rejected > 0 and (.peers | length) == 0' "$OBS_DIR/current.json" >/dev/null; then
        jq -c '. + {error:"Invalid local peer response: no usable entries"}' "$OBS_DIR/delta.json" > "$OBS_DIR/invalid.json"
        mv "$OBS_DIR/invalid.json" "$OBS_DIR/delta.json"
    else
        mv "$OBS_DIR/current.json" "$OBS_DIR/previous.json"
    fi
}

finish() {
    trap - EXIT
    jq -cn --arg pod "$POD_NAME" --arg backend "$OBS_BACKEND" \
      --arg start "$started_at" --arg error "$error" \
      --rawfile marker "$OBS_DIR/start.json" \
      --slurpfile initial "$OBS_DIR/initial.json" --slurpfile final "$OBS_DIR/final.json" \
      --slurpfile samples "$OBS_DIR/samples.jsonl" \
      '{version:1,pod:$pod,backend:$backend,backend_started_at:$start,
        marker:$marker,initial:$initial[0],final:$final[0],samples:$samples,error:$error}' \
      > "$OBS_DIR/result.json" || printf '{"error":"Sampler artifact assembly failed"}\n' > "$OBS_DIR/result.json"
    gzip -c "$OBS_DIR/result.json" > "$OBS_DIR/result.gz"
    if [ "$(wc -c < "$OBS_DIR/result.gz")" -gt 1048576 ]; then
        printf '{"error":"Sampler artifact exceeds 1 MiB compressed limit"}\n' | gzip > "$OBS_DIR/result.gz"
    fi
    printf 'DISCOVERY_POPULATION_V1_BEGIN\n'
    base64 "$OBS_DIR/result.gz"
    printf 'DISCOVERY_POPULATION_V1_END\n'
    touch "$OBS_DIR/complete"
}
# Ensure failures can also export a bounded, explicitly invalid result.
touch "$OBS_DIR/start.json"
trap 'error="${error:-Local sampler exited unexpectedly}"; finish; while :; do sleep 3600; done' EXIT
startup=$(mono)
while :; do
    if [ -s "$OBS_DIR/start.json" ] && jq -e '.ts and .msg' "$OBS_DIR/start.json" > /dev/null 2>&1; then
        started_at=$(jq -r '.ts' "$OBS_DIR/start.json")
        break
    fi
    if [ "$(math "$(mono) - $startup >= $OBS_STARTUP_TIMEOUT")" = '1.000000' ]; then
        error='No native discovery start within startup timeout'; exit 1
    fi
    sleep 0.2
done
start_epoch=$(date -u -d "$started_at" +%s.%N)
anchor=$(mono)
offset=$(math "$(date +%s.%N) - $start_epoch")
if [ "$(math "$offset < 0")" = '1.000000' ]; then
    error='Native discovery timestamp is in the future'; exit 1
fi
elapsed() { math "$offset + $(mono) - $anchor"; }
while ! fetch /debug/v1/info "$OBS_DIR/info.tmp" || ! jq -e '.listenAddresses | length > 0' "$OBS_DIR/info.tmp" > /dev/null 2>&1; do
    if [ "$(math "$(mono) - $startup >= $OBS_STARTUP_TIMEOUT")" = '1.000000' ]; then
        error='No local REST identity within startup timeout'; exit 1
    fi
    sleep 0.2
done
mv "$OBS_DIR/info.tmp" "$OBS_DIR/initial.json"
next=$(elapsed)
while [ "$(math "$(elapsed) < $OBS_DURATION")" = '1.000000' ]; do
    request_start=$(elapsed)
    sample_error=''
    collect_metrics
    metric_time=$(elapsed)
    if fetch /admin/v1/peers "$OBS_DIR/peers.tmp"; then
        if parse_peers; then
            save_delta
        else
            sample_error="Invalid local peer response: $(cat "$OBS_DIR/parse.error")"
        fi
    else
        sample_error="Local REST request failed: $(cat "$OBS_DIR/curl.error")"
    fi
    if [ -n "$sample_error" ]; then
        jq -cn --arg error "$sample_error" '{error:$error}' > "$OBS_DIR/delta.json"
    fi
    end=$(elapsed)
    jq -c --arg pod "$POD_NAME" --arg backend "$OBS_BACKEND" \
      --rawfile metrics "$OBS_DIR/metrics.txt" --argjson metric_time "$metric_time" \
      --argjson begin "$request_start" --argjson finish "$end" \
      --arg ts "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" \
      '. + {metrics:$metrics,metric_seconds:$metric_time,pod:$pod,backend:$backend,request_started_seconds:$begin,elapsed_seconds:$finish,timestamp:$ts}' \
      "$OBS_DIR/delta.json" >> "$OBS_DIR/samples.jsonl"
    # Skip missed intervals; do not create catch-up request bursts.
    next=$(math "$next + $OBS_INTERVAL")
    if [ "$(math "$next < $end")" = '1.000000' ]; then next=$end; fi
    if [ "$(math "$next > $OBS_DURATION")" = '1.000000' ]; then next=$OBS_DURATION; fi
    delay=$(math "$next - $(elapsed)")
    if [ "$(math "$delay > 0")" = '1.000000' ]; then sleep "$delay"; fi
done
if fetch /debug/v1/info "$OBS_DIR/info.tmp" && jq -e '.listenAddresses | length > 0' "$OBS_DIR/info.tmp" > /dev/null 2>&1; then
    mv "$OBS_DIR/info.tmp" "$OBS_DIR/final.json"
else
    error='Could not read final local REST identity'
fi
finish
# Regular sidecars share the pod's Always restart policy; keep completed artifacts alive.
while :; do sleep 3600; done
