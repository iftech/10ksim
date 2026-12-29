# Preserve selected native JSON events before forwarding the full node log.
# The Delivery process remains PID 1 and receives the original arguments/signals.
set -eu
mkdir -p "$DISCOVERY_EVIDENCE_DIR"
pipe_dir=$(mktemp -d /tmp/discovery-log-pipe.XXXXXX)
mkfifo "$pipe_dir/stdout"
# Debian's mawk otherwise buffers pipe input until a block fills. Interactive mode
# makes even a single final event immediately visible while the node keeps running.
awk -W interactive -v dest="$DISCOVERY_EVIDENCE_DIR/events.jsonl" -v messages="$DISCOVERY_EVIDENCE_MESSAGES" '
  BEGIN { pattern = "\"msg\"[[:space:]]*:[[:space:]]*\"(" messages ")\"" }
  {
    if ($0 ~ /^[[:space:]]*[{]/ && $0 ~ pattern) { print >> dest; close(dest) }
    print; fflush()
  }
' < "$pipe_dir/stdout" &
exec "$@" > "$pipe_dir/stdout" 2>&1
