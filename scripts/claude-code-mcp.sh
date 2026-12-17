#!/bin/sh
# Launches the locally built connector over stdio for Claude Code.
# The executable is built on this Mac (see docs/setup.md) and is never shipped in Git.
set -eu

PLUGIN_ROOT=${CLAUDE_PLUGIN_ROOT:-$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)}
BIN=${WHATSAPP_CONNECT_BIN:-}
if [ -z "$BIN" ]; then
  BIN="$PLUGIN_ROOT/bin/whatsapp-connect"
fi

if [ ! -x "$BIN" ]; then
  echo "whatsapp-connect: no executable at $BIN" >&2
  echo "Build it with scripts/server.sh build, then set the plugin's binary_path option:" >&2
  echo "  claude plugin configure whatsapp-connect@whatsapp-connect" >&2
  exit 1
fi

# An empty data_dir option means the default profile.
if [ -z "${WHATSAPP_CONNECT_DATA_DIR:-}" ]; then
  unset WHATSAPP_CONNECT_DATA_DIR
fi

# Sends need the stdio owner plus Claude Code's own ask-before-writes prompt.
case "${WHATSAPP_CONNECT_ENABLE_WRITES:-false}" in
  true|1) exec "$BIN" serve --transport stdio --log-level warn --enable-message-writes ;;
esac
exec "$BIN" serve --transport stdio --log-level warn
