#!/bin/sh
# Healthy = the tunnel exists and the last WireGuard handshake with the cloud gateway is less than 3 minutes old.
# (With PersistentKeepalive the two ends talk every 25 seconds and shake hands again about every 2 minutes, so a working tunnel always passes.)
last=$(wg show wg0 latest-handshakes 2>/dev/null | awk 'NR==1 {print $2}')
now=$(date +%s)

[ -n "$last" ] && [ "$last" -gt 0 ] && [ $((now - last)) -lt 180 ]
