# Preserve the native discovery-start event before kubelet log rotation.
set -eu
mkdir -p "$OBS_DIR"
rm -f "$OBS_DIR/node.pipe"
mkfifo "$OBS_DIR/node.pipe"
awk -v marker="$OBS_MARKER" -v dest="$OBS_DIR/start.json" '
  { print; fflush(); if (!found && index($0, marker)) {
      print > dest; close(dest); found=1
  } }
' < "$OBS_DIR/node.pipe" &
exec "$@" > "$OBS_DIR/node.pipe" 2>&1
