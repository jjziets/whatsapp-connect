#!/bin/sh
# Claude Code plugin launcher. One managed owner holds the WhatsApp link; every
# Claude Code session is a client of it.
#   WHATSAPP_OWNER_HTTP_URL           owner side listener, http://127.0.0.1:PORT/mcp
#   WHATSAPP_CONNECT_ENABLE_WRITES    true or 1 adds --enable-message-writes
#   WHATSAPP_CONNECT_BIN              client binary (default bin-client/whatsapp-connect, then bin/whatsapp-connect)
# With no owner URL the session is a plain read-only reader. This script never
# passes --owner-http-addr, so it can never start an owner or take the lock.
set -eu
WC_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
# Clients never fall back to bin/whatsapp-connect: that path is the managed
# owner's pinned binary, and an older build there still takes the lock.
WHATSAPP_CONNECT_BIN=${WHATSAPP_CONNECT_BIN:-$WC_ROOT/bin-client/whatsapp-connect}
case "$WHATSAPP_CONNECT_BIN" in
  */bin/whatsapp-connect) echo "whatsapp-connect: refusing the owner binary $WHATSAPP_CONNECT_BIN; run scripts/server.sh build-client" >&2; exit 1 ;;
esac
[ -x "$WHATSAPP_CONNECT_BIN" ] || { echo "whatsapp-connect: no client build at $WHATSAPP_CONNECT_BIN; run scripts/server.sh build-client" >&2; exit 1; }
case "${WHATSAPP_CONNECT_ENABLE_WRITES:-}" in
  true|TRUE|True|1) WC_WRITES=1 ;;
  *) WC_WRITES=0 ;;
esac
# An empty plugin option means the default profile.
set --
if [ -n "${WHATSAPP_CONNECT_DATA_DIR:-}" ]; then
  set -- --data-dir "$WHATSAPP_CONNECT_DATA_DIR"
else
  unset WHATSAPP_CONNECT_DATA_DIR
fi
if [ -n "${WHATSAPP_OWNER_HTTP_URL:-}" ]; then
  if [ "$WC_WRITES" = 1 ]; then
    exec "$WHATSAPP_CONNECT_BIN" attach --owner-http-url "$WHATSAPP_OWNER_HTTP_URL" "$@" --enable-message-writes
  fi
  exec "$WHATSAPP_CONNECT_BIN" attach --owner-http-url "$WHATSAPP_OWNER_HTTP_URL" "$@"
fi
# No owner URL: a read-only reader. It never takes the connection lock.
exec "$WHATSAPP_CONNECT_BIN" serve --transport stdio "$@"
