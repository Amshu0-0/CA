# The commands of the edge site: the laptop that sends events to the cloud site through a WireGuard tunnel.
# Run them through make (the Makefile says which target calls which command):
#
#   keys     make edge-keys     make the laptop's WireGuard key pair (once)
#   config   make edge-config   write the tunnel configuration, the producer settings and the Kafka client certificate, from what the cloud site says
#   up       make edge-up       config, build the two containers, start them, wait for the tunnel to come up
#   run      make edge-run      start a NEW run: its name, how many events, how fast (RUN=... TOTAL=... RATE=...)
#   down     make edge-down     stop both containers (the events on disk are kept; --wipe deletes them too)
#   status   make tunnel-status containers, tunnel handshake, where does the connection break (the probe), the producer's numbers
#   proof    make tunnel-proof  the evidence that the tunnel works and is the only way in (saved in evidence/)
#   rest     make rest-demo     the documented REST endpoint: what it is, how it is protected, and calls to it through the tunnel
#   health   make health        several signals from outside the thing they watch, and one verdict: OPERATING, DEGRADED or STOPPED (healthlib.py)
#   egress   make egress        how much the cloud site sent to this laptop (the billed direction) and received from it (free), from WireGuard's counters
#
# Everything private goes to .secrets/edge/ (Git ignores it): the laptop's private WireGuard key, the tunnel configuration (which holds it), the
# Kafka client certificate and key, and the producer settings. Nothing private is printed. The public addresses of the cloud site are replaced by
# <gateway-public-ip> and <server-public-ip> in everything that is printed or saved, so the evidence can be published.

import argparse
import ipaddress
import json
import os
import socket
import subprocess
import sys
import time
import traceback
import urllib.request
from datetime import datetime, timezone

import ca4lib as lib
import healthlib
import wgkeys

ROOT = lib.ROOT
SECRETS = ROOT / ".secrets" / "edge"
COMPOSE_FILE = ROOT / "edge" / "docker-compose.yml"

# What gets replaced in printed text: {real value: placeholder}. Filled when an address becomes known.
MASKS = {}
TRANSCRIPT = []


def say(text=""):
    for real, placeholder in MASKS.items():
        text = text.replace(real, placeholder)

    TRANSCRIPT.append(text)
    print(text, flush=True)


def terraform_output(name):
    terraform = os.environ.get("TERRAFORM", "terraform")
    done = subprocess.run([terraform, "-chdir=" + str(ROOT / "infra" / "terraform"), "output", "-raw", name], capture_output=True, text=True)

    if done.returncode != 0 or not done.stdout.strip():
        raise lib.Fail("Terraform does not know " + name + ", so there is no cloud site to connect to. Build it with:  make cluster-up")

    return done.stdout.strip()


def addresses():
    """The two public addresses of the cloud site (and the masks for them)."""
    gateway, server = terraform_output("gateway_public_ip"), terraform_output("server_public_ip")
    MASKS[gateway] = "<gateway-public-ip>"
    MASKS[server] = "<server-public-ip>"
    return gateway, server


# ---------------------------------------------------------------- what is written to .secrets/edge (pure functions, tested in tests/test_edge_config.py)

def wg_conf(private_key, gateway_public_key, endpoint, edge_ip, tunnel_cidr, gateway_ip, cloud_subnet, mtu):
    """The laptop's end of the tunnel. AllowedIPs is the list of addresses that go through the tunnel, and the only addresses the cloud may
    send back: the gateway's tunnel address and the cloud subnet. Everything else uses the ordinary internet path."""
    prefix = ipaddress.ip_network(tunnel_cidr).prefixlen

    return (
        "# Written by scripts/edge.py (make edge-config). It holds the private key: do not share it, Git ignores this folder.\n"
        "[Interface]\n"
        f"PrivateKey = {private_key}\n"
        f"Address = {edge_ip}/{prefix}\n"
        f"MTU = {mtu}\n"
        "\n"
        "[Peer]\n"
        f"PublicKey = {gateway_public_key}\n"
        f"Endpoint = {endpoint}\n"
        f"AllowedIPs = {gateway_ip}/32, {cloud_subnet}\n"
        "PersistentKeepalive = 25\n"
    )


def producer_env(broker, topic, run_id, total, rate, probe_public, rest_address, tunnel_gateway, site="edge"):
    """The settings of the edge producer container, one NAME=value per line (edge/docker-compose.yml reads the file)."""
    lines = [
        "# Written by scripts/edge.py (make edge-config). No secret in this file: the certificate files are mounted separately.",
        f"KAFKA_BROKER={broker}",
        f"KAFKA_TOPIC={topic}",
        "KAFKA_SSL_CA_FILE=/etc/pki/kafka-client/ca.crt",
        "KAFKA_SSL_CERT_FILE=/etc/pki/kafka-client/tls.crt",
        "KAFKA_SSL_KEY_FILE=/etc/pki/kafka-client/tls.key",
        "DATASET_FILE=Friday-Morning-5000-mixed-bot.csv",
        "PRODUCER_METRICS_PORT=8001",
        f"SITE_NAME={site}",
        f"EDGE_RUN_ID={run_id}",
        f"EDGE_EVENT_TOTAL={total}",
        f"EDGE_RATE={rate}",
        f"REST_ADDRESS={rest_address}",
        f"PROBE_GATEWAY_TUNNEL={tunnel_gateway}:22",
        f"PROBE_KAFKA={broker}",
        f"PROBE_GATEWAY_PUBLIC={probe_public}",
    ]
    return "\n".join(lines) + "\n"


def read_env(path):
    values = {}

    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                name, _, value = line.partition("=")
                values[name.strip()] = value.strip()

    return values


def new_run_id():
    return "run-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")


# ---------------------------------------------------------------- docker

def compose(*args, timeout=600):
    # Docker Compose reads these from the environment: the edge network, and the one mapping from the two names to the server's address
    # (extra_hosts in edge/docker-compose.yml). Nothing is written to a file for them.
    env = {**os.environ, "EDGE_LAN_CIDR": lib.config_file("edge_lan_cidr", "10.30.0.0/24"),
           "CLOUD_SERVER_IP": lib.server_private_ip(), "KAFKA_NAME": lib.config_file("kafka_name"), "API_NAME": lib.config_file("api_name")}

    try:
        return subprocess.run(["docker", "compose", "-f", str(COMPOSE_FILE), *args], env=env, timeout=timeout).returncode
    except FileNotFoundError:
        raise lib.Fail("docker was not found. Install Docker Desktop, start it, and try again.")
    except subprocess.TimeoutExpired:
        raise lib.Fail("docker compose did not finish within " + str(timeout) + " seconds.")


def exec_in(container, *command, timeout=60):
    code, out, err = lib.docker("exec", container, *command, timeout=timeout)
    return code, out.strip(), err.strip()


def names_lead_to_server(tries=5, pause=2.0):
    """Do the two names (kafka_name, api_name) lead to the server's address INSIDE the producer container? (The hosts entries belong to the tunnel
    container, and the producer shares them.) Returns (ok, lines to show). It tries a few times: the producer may still be starting."""
    server_ip = lib.server_private_ip()
    names = [lib.config_file("kafka_name"), lib.config_file("api_name")]
    snippet = (
        "import socket, sys\n"
        "bad = 0\n"
        "for name in sys.argv[1:]:\n"
        "    try:\n"
        "        print(name + ' -> ' + socket.gethostbyname(name))\n"
        "    except OSError as error:\n"
        "        print(name + ' -> NOT FOUND (' + str(error) + ')')\n"
        "        bad += 1\n"
        "sys.exit(1 if bad else 0)\n"
    )
    lines = []

    for attempt in range(tries):
        code, out, err = exec_in(lib.EDGE_PRODUCER, "python", "-c", snippet, *names)
        lines = [line for line in (out or err).splitlines() if line.strip()]

        if code == 0 and len(lines) == len(names) and all(line.endswith("-> " + server_ip) for line in lines):
            return True, lines

        if attempt < tries - 1:
            time.sleep(pause)

    return False, lines or ["(the producer container did not answer)"]


def handshake_age():
    """Seconds since the last WireGuard handshake, 0.0 if there was one just now, or None when there was none (or the tunnel is down)."""
    code, out, _ = exec_in(lib.EDGE_WG, "wg", "show", "wg0", "latest-handshakes")

    if code != 0 or not out:
        return None

    stamp = int(out.split()[-1])

    if stamp == 0:
        return None

    return max(0.0, time.time() - stamp)


def wait_for_handshake(seconds):
    deadline = time.monotonic() + seconds

    while time.monotonic() < deadline:
        age = handshake_age()

        if age is not None and age < 180:
            return age

        time.sleep(2)

    return None


def producer_numbers():
    """A few numbers from the producer's /metrics page (published on 127.0.0.1:8001 of this computer), or None."""
    try:
        with urllib.request.urlopen("http://127.0.0.1:8001/metrics", timeout=3) as page:
            text = page.read().decode()
    except OSError:
        return None

    wanted = ("producer_kafka_connected", "producer_spool_events", "producer_spool_oldest_seconds", "producer_events_created_total",
              "producer_messages_sent_total", "producer_run_events_total", "producer_sending", "producer_breaker_open")
    found = {}

    for line in text.splitlines():
        for name in wanted:
            if line.startswith(name + " "):
                found[name] = float(line.split()[1])

    return found


# ---------------------------------------------------------------- commands

def cmd_keys(args):
    SECRETS.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(SECRETS, 0o700)
    key, pub = SECRETS / "wg-edge.key", SECRETS / "wg-edge.pub"

    if key.exists() and pub.exists():
        say("The laptop's WireGuard key pair exists already: .secrets/edge/wg-edge.key (private, stays here) and wg-edge.pub (public).")
        return

    private = wgkeys.generate_private()
    descriptor = os.open(key, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)

    with os.fdopen(descriptor, "w") as f:
        f.write(private + "\n")

    pub.write_text(wgkeys.public_from_private(private) + "\n")
    say("Made the laptop's WireGuard key pair:")
    say("  .secrets/edge/wg-edge.key   private key. It never leaves this computer and is never printed.")
    say("  .secrets/edge/wg-edge.pub   public key: " + pub.read_text().strip() + "   (the cloud gateway is told this one by make cluster-up)")


def cmd_config(args):
    key, gateway_pub_file = SECRETS / "wg-edge.key", SECRETS / "gateway.pub"

    if not key.exists():
        raise lib.Fail("There is no laptop key yet. Run:  make edge-keys")

    if not gateway_pub_file.exists():
        raise lib.Fail("The cloud gateway's public key is not here yet (.secrets/edge/gateway.pub). make cluster-up fetches it. Run:  make cluster-up")

    gateway_public, _ = addresses()
    endpoint = gateway_public + ":" + lib.config_file("wireguard_port", "51820")
    broker = lib.config_file("kafka_name") + ":" + lib.config_file("kafka_external_port", "30092")
    topic = lib.config_value("pipeline-config", "KAFKA_TOPIC")

    # The tunnel configuration.
    conf = wg_conf(key.read_text().strip(), gateway_pub_file.read_text().strip(), endpoint, lib.config_file("tunnel_edge_ip"),
                   lib.config_file("tunnel_cidr"), lib.config_file("tunnel_gateway_ip"), lib.config_file("subnet_cidr"), lib.config_file("wireguard_mtu", "1380"))
    descriptor = os.open(SECRETS / "wg0.conf", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)

    with os.fdopen(descriptor, "w") as f:
        f.write(conf)

    # The Kafka client certificate: made by the bootstrap Job inside the cluster; the administrator reads it with kubectl.
    # The folder and the files are readable by everybody who can open the folder .secrets/edge (which is for this user only): Docker Desktop
    # does not carry file owners into the container, and the producer runs there as an ordinary user (1000).
    pki = SECRETS / "pki"
    pki.mkdir(exist_ok=True, mode=0o755)
    os.chmod(pki, 0o755)

    for name, secret, item in (("tls.crt", "kafka-client-producer", "tls.crt"), ("tls.key", "kafka-client-producer", "tls.key"), ("ca.crt", "kafka-client-producer", "ca.crt")):
        (pki / name).write_bytes(lib.secret_value(secret, item))
        os.chmod(pki / name, 0o644)

    # The producer settings. An existing run is kept unless a new one is asked for, so "make edge-up" after a reboot carries on with the same run.
    old = read_env(SECRETS / "producer.env")
    run_id = args.run or (old.get("EDGE_RUN_ID") if not args.new_run else None) or new_run_id()
    total = args.total if args.total is not None else (int(old["EDGE_EVENT_TOTAL"]) if "EDGE_RUN_ID" in old and not args.run and not args.new_run else 200)
    rate = args.rate if args.rate is not None else float(old.get("EDGE_RATE", "20"))
    rest_address = lib.config_file("api_name") + ":" + lib.config_file("rest_node_port", "30080")

    (SECRETS / "producer.env").write_text(producer_env(broker, topic, run_id, total, rate, gateway_public + ":22", rest_address, lib.config_file("tunnel_gateway_ip")))

    say("Edge configuration written to .secrets/edge/:")
    say(f"  tunnel   {lib.config_file('tunnel_edge_ip')} (this laptop)  <->  {lib.config_file('tunnel_gateway_ip')} (gateway) at {endpoint}, MTU {lib.config_file('wireguard_mtu', '1380')}")
    say(f"  Kafka    {broker} through the tunnel, mutual TLS, client certificate of the Secret kafka-client-producer")
    say(f"  names    {lib.config_file('kafka_name')} and {lib.config_file('api_name')} lead to {lib.server_private_ip()} (hosts entries of the tunnel container, from infra/config.yml)")
    say(f"  run      {run_id}: {total or 'no limit'} events at {rate:g} per second")


def cmd_up(args):
    cmd_config(args)
    say()
    say("Building the two containers (the first time this takes a few minutes) ...")

    if compose("build") != 0:
        raise lib.Fail("docker compose could not build the images. Read the error above. Is Docker Desktop running?")

    if compose("up", "-d") != 0:
        raise lib.Fail("docker compose could not start the containers. Read the error above.")

    ok, lines = names_lead_to_server()

    for line in lines:
        say("  name  " + line)

    if not ok:
        raise lib.Fail("Inside the producer container the two names do not lead to the server's address (" + lib.server_private_ip() + "). The hosts entries (extra_hosts of the wg service in "
                       "edge/docker-compose.yml) are made by make edge-up from infra/config.yml. Look at  docker exec ca4-edge-producer cat /etc/hosts  and send the lines to your assistant.")

    say()
    say("Waiting for the WireGuard handshake with the cloud gateway (up to 60 seconds) ...")
    age = wait_for_handshake(60)

    if age is None:
        raise lib.Fail("The tunnel did not come up: no WireGuard handshake in 60 seconds. Run:  make tunnel-status   (it says where the connection breaks). "
                       "The usual causes: your internet address changed (make cluster-up updates the firewall), or Docker Desktop's kernel has no WireGuard (README, Troubleshooting).")

    say(f"Tunnel is up: last handshake {age:.0f} seconds ago.")
    say("The producer is running. Look at it with:  make tunnel-status     Prove the tunnel with:  make tunnel-proof")


def cmd_run(args):
    if args.run is None and not args.new_run:
        args.new_run = True

    cmd_config(args)

    if compose("up", "-d", "--no-deps", "--force-recreate", "producer") != 0:
        raise lib.Fail("docker compose could not restart the producer. Is the edge up?  Run:  make edge-up")

    say("The producer was restarted with the new run. Watch it with:  make tunnel-status")


def cmd_down(args):
    code = compose("down", *(["--volumes"] if args.wipe else []))

    if code != 0:
        raise lib.Fail("docker compose could not stop the containers.")

    say("Edge site stopped." + (" The spool (events that waited on disk) was deleted too." if args.wipe else " The spool volume was kept: events that waited on disk are sent after the next make edge-up."))


def cmd_status(args):
    say("Edge site")
    code, out, _ = lib.docker("ps", "-a", "--filter", "name=ca4-edge", "--format", "{{.Names}}  {{.Status}}")
    say("  containers:")

    for line in (out.strip().splitlines() if code == 0 and out.strip() else ["(none: run  make edge-up)"]):
        say("    " + line)

    if not lib.edge_running():
        say("  The edge containers are not both running. Start them with:  make edge-up")
        return

    age = handshake_age()
    say("  tunnel handshake: " + (f"{age:.0f} seconds ago" if age is not None else "NONE (the tunnel is down or never came up)"))

    code, out, err = exec_in(lib.EDGE_PRODUCER, "python", "probe.py")
    try:
        probe = json.loads(out.splitlines()[-1])
        say("  probe: " + probe["sentence"])
        say("         gateway through the tunnel: " + ("answers" if probe["checks"]["gateway_tunnel"] else "no answer") +
            ",  Kafka door through the tunnel: " + ("answers" if probe["checks"]["kafka_door"] else "no answer") +
            ",  gateway outside the tunnel: " + {True: "answers", False: "no answer", None: "not checked"}[probe["checks"]["gateway_outside"]])
    except (ValueError, IndexError, KeyError):
        say("  probe: could not run (" + (err or out or "no output")[:200] + ")")

    numbers = producer_numbers()

    if numbers is None:
        say("  producer numbers: http://127.0.0.1:8001/metrics does not answer")
        return

    say("  producer: connected to Kafka = " + ("yes" if numbers.get("producer_kafka_connected") == 1 else "NO") +
        f", events made {numbers.get('producer_events_created_total', 0):.0f}, confirmed by Kafka {numbers.get('producer_messages_sent_total', 0):.0f}" +
        f", waiting on disk {numbers.get('producer_spool_events', 0):.0f} (oldest {numbers.get('producer_spool_oldest_seconds', 0):.0f} s)")
    say("  circuit breaker of the shipper: " + ("OPEN (3 or more failures in a row: only small trial batches are sent until Kafka confirms one)"
                                             if numbers.get("producer_breaker_open") == 1 else "closed (normal)"))
    env = read_env(SECRETS / "producer.env")
    say(f"  run: {env.get('EDGE_RUN_ID', '?')}, {env.get('EDGE_EVENT_TOTAL', '?')} events")


def cmd_proof(args):
    """The evidence for the connectivity model: the tunnel carries traffic, TLS works through it, and nothing else reaches the cloud site."""
    if not lib.edge_running():
        raise lib.Fail("The edge containers are not running. Start them with:  make edge-up")

    gateway_public, server_public = addresses()
    server_ip = lib.server_private_ip()
    say("TUNNEL PROOF  " + datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
    say("Connectivity model: site-to-site WireGuard tunnel, edge laptop <-> cloud gateway (UDP " + lib.config_file("wireguard_port", "51820") + ").")
    say()

    say("1. The tunnel, seen from the laptop (docker exec ca4-edge-wg wg show wg0) - no private key is shown")
    code, out, _ = exec_in(lib.EDGE_WG, "wg", "show", "wg0")

    for line in out.splitlines():
        say("   " + line)

    say()
    say("2. Which addresses use the tunnel (ip route inside the edge network): only the gateway and the cloud subnet")

    for line in exec_in(lib.EDGE_WG, "ip", "route")[1].splitlines():
        say("   " + line)

    say()
    say("3. Where does the connection break, if it does? (the probe; make tunnel-status runs it too)")
    code, out, _ = exec_in(lib.EDGE_PRODUCER, "python", "probe.py")

    try:
        probe = json.loads(out.splitlines()[-1])
        say("   " + probe["sentence"])
        say("   " + json.dumps(probe["checks"]))
        probe_ok = probe["verdict"] == "ok"
    except (ValueError, IndexError, KeyError):
        say("   the probe did not run: " + out[:200])
        probe_ok = False

    say()
    say(f"4. Mutual TLS through the tunnel to the Kafka door {lib.config_file('kafka_name')}:{lib.config_file('kafka_external_port', '30092')} (the name leads to {server_ip}, from the hosts file of the tunnel container)")
    snippet = (
        "import os, socket, ssl\n"
        "host, port = os.environ['PROBE_KAFKA'].rsplit(':', 1)\n"
        "ctx = ssl.create_default_context(cafile=os.environ['KAFKA_SSL_CA_FILE'])\n"
        "ctx.load_cert_chain(os.environ['KAFKA_SSL_CERT_FILE'], os.environ['KAFKA_SSL_KEY_FILE'])\n"
        "print('name ' + host + ' leads to ' + socket.gethostbyname(host))\n"
        "with socket.create_connection((host, int(port)), 5) as raw:\n"
        "    with ctx.wrap_socket(raw, server_hostname=host) as tls:\n"
        "        names = [value for kind, value in tls.getpeercert().get('subjectAltName', ())]\n"
        "        print('TLS handshake ok: ' + tls.version() + ', ' + tls.cipher()[0])\n"
        "        print('server certificate (checked against the CA of the stack) names: ' + ', '.join(names))\n"
        "        print('the laptop showed its own client certificate: Kafka accepts only clients that the stack CA signed')\n"
    )
    code, out, err = exec_in(lib.EDGE_PRODUCER, "python", "-c", snippet)

    for line in (out or err).splitlines():
        say("   " + line)

    tls_ok = code == 0
    say()
    say("5. The REST API through the tunnel (HTTPS; the login is read with kubectl and is not printed)")
    health = lib.rest_get_edge("/health", login=False)
    say(f"   GET /health   without login -> {health[0] if health[0] else 'no answer'} {health[1].strip()[:80] if health[0] else health[1]}")
    stats = lib.rest_get_edge("/stats")
    say(f"   GET /stats    with login    -> {stats[0] if stats[0] else 'no answer'} {stats[1].strip()[:120]}")
    rest_ok = health[0] == 200 and stats[0] == 200
    say()

    say("6. The same cloud addresses from this computer OUTSIDE the tunnel (they must NOT answer; only SSH and the WireGuard UDP port are open to the internet)")
    outside_ok = True

    for label, host, port, must_answer in (("server  Kubernetes API  6443", server_public, 6443, False), ("server  REST node port  " + lib.config_file("rest_node_port", "30080"), server_public, int(lib.config_file("rest_node_port", "30080")), False),
                                           ("server  Kafka node port " + lib.config_file("kafka_external_port", "30092"), server_public, int(lib.config_file("kafka_external_port", "30092")), False),
                                           ("gateway Kafka node port (not there)", gateway_public, int(lib.config_file("kafka_external_port", "30092")), False),
                                           ("server  SSH 22 (administration, from the admin address only)", server_public, 22, True)):
        try:
            socket.create_connection((host, port), 3).close()
            answered = True
        except OSError:
            answered = False

        verdict = "answers" if answered else "no answer (closed or filtered)"
        good = answered == must_answer
        outside_ok = outside_ok and good
        say(f"   {label:<62} {verdict:<32} {'as expected' if good else 'NOT AS EXPECTED'}")

    say()
    ok = probe_ok and tls_ok and rest_ok and outside_ok
    say("RESULT: " + ("PASS - the tunnel carries traffic, TLS and the REST API work through it, and nothing else reaches the cloud site from outside"
                      if ok else "FAIL - read the lines above; run  make tunnel-status  to see where the connection breaks"))

    if args.save:
        path = ROOT / args.save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(TRANSCRIPT) + "\n")
        print("(saved in " + args.save + ")")

    if not ok:
        sys.exit(1)


def cmd_rest(args):
    """The documented REST endpoint (assignment: location, access path, security controls) and calls to it."""
    if not lib.edge_running():
        raise lib.Fail("The edge containers are not running. Start them with:  make edge-up")

    addresses()
    server_ip = lib.server_private_ip()
    port = lib.config_file("rest_node_port", "30080")
    run = read_env(SECRETS / "producer.env").get("EDGE_RUN_ID", "")
    total = read_env(SECRETS / "producer.env").get("EDGE_EVENT_TOTAL", "0")

    say("REST API of the pipeline (service restapi, namespace " + lib.NS + ")")
    api_name = lib.config_file("api_name")
    say(f"  Location        cloud site (AWS {lib.config_file('region')}), subnet {lib.config_file('subnet_cidr')}, the k3s server at {server_ip}, node port {port} -> pod port 8443")
    say(f"  Access path     edge laptop -> {api_name} (the hosts entry of the tunnel container leads to {server_ip}) -> WireGuard tunnel ({lib.config_file('tunnel_edge_ip')} -> {lib.config_file('tunnel_gateway_ip')}) -> VPC route -> node port {port}")
    say(f"  Security        HTTPS only (certificate of the stack CA, with the name {api_name}); HTTP basic login on every path except /health and /ready;")
    say(f"                  AWS security group: node port {port} open only to the tunnel range {lib.config_file('tunnel_cidr')}, not to the internet;")
    say("                  NetworkPolicy restapi-ingress; the REST API reads MongoDB with a read-only account")
    say()

    calls = [("/health", False), ("/stats", False), ("/stats", True)]

    if run:
        calls.append((f"/runs/{run}?expected={total}" if total != "0" else f"/runs/{run}", True))

    calls.append(("/alerts", True))

    for path, login in calls:
        status, body = lib.rest_get_edge(path, login=login)
        text = body.strip().replace("\n", " ")
        say(f"  GET {path:<46} {'with login   ' if login else 'without login'} -> {status if status else 'no answer'}  {text[:150] + ('...' if len(text) > 150 else '')}")

    if args.save:
        path = ROOT / args.save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(TRANSCRIPT) + "\n")
        print("(saved in " + args.save + ")")


class HealthReader:
    """The real answers for healthlib.collect(): each method asks one route, and may raise when that route cannot be asked (the caller then says "could not ask")."""

    def edge_running(self):
        return lib.edge_running()

    def spool_limit(self):
        return int(read_env(SECRETS / "producer.env").get("SPOOL_MAX_EVENTS", "200000"))

    def handshake_age(self):
        return handshake_age()

    def probe(self):
        code, out, err = exec_in(lib.EDGE_PRODUCER, "python", "probe.py")
        return json.loads(out.splitlines()[-1])["verdict"]

    def producer_numbers(self):
        return producer_numbers()

    def rest_health(self):
        return lib.rest_get_edge("/health", login=False)[0]

    def rest_ready(self):
        return lib.rest_get_edge("/ready", login=False)[0]

    def stored(self):
        status, body = lib.rest_get_edge("/stats", login=True)
        return json.loads(body)["documents"] if status == 200 else None

    def pods(self):
        try:
            return healthlib.pod_summary(lib.kube_json("-n", lib.NS, "get", "pods", timeout=20))
        except lib.Fail:
            return None


def transfer_numbers():
    """(bytes the cloud site sent to this laptop, bytes it received from it) from WireGuard's counters in the tunnel container, or None."""
    code, out, _ = exec_in(lib.EDGE_WG, "wg", "show", "wg0", "transfer")
    return healthlib.parse_transfer(out) if code == 0 else None


def cmd_health(args):
    sig = healthlib.collect(HealthReader())
    verdict, findings = healthlib.classify(sig)
    traffic = transfer_numbers() if sig["edge_running"] else None
    healthlib.render(sig, verdict, findings, say, datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z"),
                     egress_line=healthlib.egress_row(*traffic) if traffic else None)

    if args.save:
        path = ROOT / args.save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(TRANSCRIPT) + "\n")
        print("(saved in " + args.save + ")")

    if args.strict and verdict != healthlib.OPERATING:
        sys.exit(1)


def cmd_egress(args):
    """What the tunnel carried, split by direction. AWS bills the data that LEAVES the cloud site to the internet, and not the data that enters it."""
    if not lib.edge_running():
        raise lib.Fail("The edge containers are not running. Start them with:  make edge-up")

    traffic = transfer_numbers()

    if traffic is None:
        raise lib.Fail("WireGuard has no counters: the tunnel is down. Bring it up with:  make tunnel-up")

    received, sent = traffic
    say("Traffic through the tunnel since it was last brought up (WireGuard's counters, read on this laptop; they start again at zero when the tunnel is brought up again)")
    say(f"  cloud site -> laptop  {healthlib.human_bytes(received):>10}   data OUT of AWS to the internet: the direction AWS bills (the acknowledgements, the REST answers, and what Prometheus asks the producer)")
    say(f"  laptop -> cloud site  {healthlib.human_bytes(sent):>10}   data INTO AWS: free (the events themselves, and what Prometheus reads from the producer)")
    share = healthlib.egress_share(received, sent)
    say("  " + share[0].upper() + share[1:] + ".")
    say("  Kafka is in one site only, so no broker traffic crosses the boundary. Why this is small, and what would make it large: design.md section 5.")

    if args.save:
        path = ROOT / args.save
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(TRANSCRIPT) + "\n")
        print("(saved in " + args.save + ")")


def main():
    parser = argparse.ArgumentParser(description="The edge site: keys, configuration, containers, status and proof.")
    parser.add_argument("command", choices=["keys", "config", "up", "run", "down", "status", "proof", "rest", "health", "egress"])
    parser.add_argument("--run", help="name of the run (default: the current one, or a new name from the date)")
    parser.add_argument("--new-run", action="store_true", help="start a new run with a new name")
    parser.add_argument("--total", type=int, help="how many events the run has (0 = no limit; default for a first run: 200)")
    parser.add_argument("--rate", type=float, help="events per second (default 20)")
    parser.add_argument("--wipe", action="store_true", help="down: also delete the spool volume")
    parser.add_argument("--save", metavar="FILE", help="proof, rest, health, egress: also save the text in this file")
    parser.add_argument("--strict", action="store_true", help="health: exit with an error unless the verdict is OPERATING (for scripts)")
    args = parser.parse_args()

    try:
        {"keys": cmd_keys, "config": cmd_config, "up": cmd_up, "run": cmd_run, "down": cmd_down, "status": cmd_status, "proof": cmd_proof, "rest": cmd_rest,
         "health": cmd_health, "egress": cmd_egress}[args.command](args)
    except lib.Fail as problem:
        print("\nFAILED: " + str(problem))
        sys.exit(1)
    except Exception:
        traceback.print_exc()
        print("\nFAILED: the script itself broke (see the error above). Paste it to your assistant.")
        sys.exit(1)


if __name__ == "__main__":
    main()
