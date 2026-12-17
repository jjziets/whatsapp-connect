#!/bin/sh
# Serves the connector over streamable HTTP on loopback for a remote MCP client
# (Claude and Claude Duet custom connectors) behind a tunnel such as Cloudflare Tunnel.
# The bearer token is read from the macOS Keychain and never written to disk or Git.
# Sending and forwarding stay unavailable: the server allows message writes over stdio only.
set -eu

WC_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
BIN=${WHATSAPP_CONNECT_BIN:-$WC_ROOT/bin/whatsapp-connect}
ADDR=${WHATSAPP_CONNECT_HTTP_ADDR:-127.0.0.1:8765}
KEYCHAIN_SERVICE=${WHATSAPP_CONNECT_TOKEN_SERVICE:-whatsapp-connect-http-reader}

case "$ADDR" in
  127.0.0.1:*) ;;
  *) echo "http-reader: refusing $ADDR; bind to 127.0.0.1 and let the tunnel publish it" >&2; exit 2 ;;
esac

if [ ! -x "$BIN" ]; then
  echo "http-reader: no executable at $BIN; run scripts/server.sh build first" >&2
  exit 1
fi

if ! WHATSAPP_MCP_TOKEN=$(security find-generic-password -s "$KEYCHAIN_SERVICE" -a "$USER" -w 2>/dev/null); then
  echo "http-reader: no token in the Keychain under service $KEYCHAIN_SERVICE" >&2
  echo "Create one with docs/claude-duet.md, step 2." >&2
  exit 1
fi
if [ "${#WHATSAPP_MCP_TOKEN}" -lt 40 ]; then
  echo "http-reader: token is shorter than 40 characters; generate a longer one" >&2
  exit 1
fi
export WHATSAPP_MCP_TOKEN

exec "$BIN" serve --transport http --addr "$ADDR" --log-level warn "$@"
