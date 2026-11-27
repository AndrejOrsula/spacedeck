#!/usr/bin/env bash
# Verify the Node copy owned by this job's private CI environment.
set -euo pipefail

test "$SPACEDECK_CI_TOOLS" = "$SPACEDECK_CI_ROOT/tools"
node_path="$SPACEDECK_CI_TOOLS/bin/node"
test "$SPACEDECK_VERIFY_NODE" = "$node_path"
test -f "$node_path"
test -x "$node_path"
test ! -L "$node_path"
test "$(command -v node)" = "$node_path"
node_version="$("$node_path" --version)"
case "$node_version" in
  v24.*) ;;
  *) echo "Expected Node 24 at $node_path, found $node_version" >&2; exit 1 ;;
esac
printf 'Private Node: %s (%s)\n' "$node_path" "$node_version"
