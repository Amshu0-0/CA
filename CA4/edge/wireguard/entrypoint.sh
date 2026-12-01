#!/bin/bash
# Brings the tunnel up from /config/wg0.conf (mounted read-only from .secrets/edge/wg0.conf) and then waits.
#
# After this the container stays up whatever happens to the tunnel: the failure drill brings the tunnel down and up again with
#   docker exec ca4-edge-wg wg-quick down wg0      and      docker exec ca4-edge-wg wg-quick up wg0
# and the producer, which shares this container's network, keeps running the whole time.
set -euo pipefail

if [ ! -s /config/wg0.conf ]; then
  echo "tunnel: /config/wg0.conf is missing or empty. Run: make edge-config" >&2
  exit 1
fi

# wg-quick wants the file in /etc/wireguard, readable by root only (it holds the private key).
install -d -m 0700 /etc/wireguard
install -m 0600 /config/wg0.conf /etc/wireguard/wg0.conf

# The fallback (wireguard-go) needs the device /dev/net/tun. Docker allows a container to make it with NET_ADMIN; if it is there already, nothing happens.
if [ ! -c /dev/net/tun ]; then
  mkdir -p /dev/net && mknod /dev/net/tun c 10 200 2>/dev/null || true
fi

wg-quick up wg0

if pidof wireguard-go >/dev/null 2>&1; then
  how="userspace (wireguard-go): the kernel of Docker has no WireGuard"
else
  how="kernel"
fi

echo "tunnel: wg0 is up ($how). Public key of this end: $(wg show wg0 public-key)"

# On "docker stop" take the tunnel down cleanly.
trap 'wg-quick down wg0 >/dev/null 2>&1 || true; exit 0' TERM INT

# Wait forever, but wake up for signals.
while true; do
  sleep 3600 &
  wait $!
done
