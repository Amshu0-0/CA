# Where does the connection to the cloud break? One command, three checks, one sentence.
#
#   docker compose exec -T producer python probe.py      (make tunnel-status runs it)
#
# It runs inside the edge container, which shares the network of the WireGuard container, so it sees what the producer sees. The three checks,
# each a plain TCP connect:
#   gateway_tunnel   the gateway's tunnel address (PROBE_GATEWAY_TUNNEL, the SSH port): works only when the tunnel itself carries traffic.
#   kafka_door       the Kafka door of the cloud site (PROBE_KAFKA: kafka.ca4.internal, node port 30092): works when the tunnel AND the cloud site are fine.
#   gateway_outside  the gateway's public address (SSH port), on the ordinary internet path, outside the tunnel: tells "the tunnel is broken"
#                    apart from "the gateway machine or your internet is gone".
# The verdict comes from the three results (see diagnose). Exit code 0 only when everything is fine.

import json
import os
import socket
import sys


def tcp_ok(host, port, timeout=3.0):
    try:
        socket.create_connection((host, port), timeout).close()
        return True
    except OSError:
        return False


def diagnose(gateway_tunnel, kafka_door, gateway_outside):
    """The verdict as (code, sentence). gateway_outside may be None when the public address is not known (the check was not made)."""
    if kafka_door:
        return "ok", "OK: the tunnel carries traffic and the Kafka door of the cloud site answers."

    if gateway_tunnel:
        return "cloud", "CLOUD SITE: the tunnel works, but the Kafka door does not answer. Check the k3s server and the kafka pod (make status)."

    if gateway_outside:
        return "tunnel", "TUNNEL: the gateway machine answers outside the tunnel, but nothing passes through it. Bring the tunnel up again: make tunnel-up"

    if gateway_outside is None:
        return "tunnel", "TUNNEL OR INTERNET: nothing passes through the tunnel, and the public address of the gateway is not known here, so the second check was skipped."

    return "outside", "GATEWAY OR INTERNET: the gateway machine does not answer even outside the tunnel. Check your internet connection, and that your public address did not change (make cluster-up updates the firewall)."


def split(address):
    host, _, port = address.rpartition(":")
    return host, int(port)


def main():
    missing = [name for name in ("PROBE_GATEWAY_TUNNEL", "PROBE_KAFKA") if not os.environ.get(name)]

    if missing:
        sys.exit(", ".join(missing) + " not set. make edge-config writes them into .secrets/edge/producer.env (no address is built into the program)")

    tunnel = split(os.environ["PROBE_GATEWAY_TUNNEL"])
    door = split(os.environ["PROBE_KAFKA"])
    outside = os.environ.get("PROBE_GATEWAY_PUBLIC", "")

    results = {
        "gateway_tunnel": tcp_ok(*tunnel),
        "kafka_door": tcp_ok(*door),
        "gateway_outside": tcp_ok(*split(outside)) if outside else None,
    }
    code, sentence = diagnose(**results)
    print(json.dumps({"verdict": code, "checks": results, "sentence": sentence}))
    sys.exit(0 if code == "ok" else 1)


if __name__ == "__main__":
    main()
