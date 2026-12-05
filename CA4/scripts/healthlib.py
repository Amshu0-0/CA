# make health: several signals, each taken from OUTSIDE the thing it watches, and one verdict: OPERATING, DEGRADED or STOPPED.
#
# Why this exists. On Nov 12 the professor said that a system that trusts ONE signal is fragile (the Microsoft outage: one health check was wrong, and
# healthy servers were switched off), that something must watch the watcher with a DIFFERENT signal, and that the risk section must say, for each
# failure, whether the system still operates, runs degraded or shuts down gracefully. On Dec 3 he asked what happens when the monitoring goes down.
# Prometheus cannot tell anybody that Prometheus is down, so this command asks from the laptop, through five independent routes:
#   1. Docker on this laptop           are the two edge containers running
#   2. the WireGuard handshake         is the tunnel alive (read inside the tunnel container)
#   3. the probe                       three TCP checks that tell the tunnel, the cloud site and the internet apart
#   4. the producer's own numbers      its spool, its Kafka connection, its circuit breaker (read on this laptop, no cloud needed)
#   5. the REST API through the tunnel /health, /ready (MongoDB behind it), and the number of stored flows twice, a few seconds apart
#   6. Kubernetes (through the SSH forward)  which pods are ready: the pipeline and, separately, the monitoring
# None of them needs Prometheus, Loki or Grafana, so the answer is there when the monitoring is not.
#
# This file has no input or output of its own except what it is given (a "reader" object and a function that prints), so tests/test_health.py runs it
# against made-up signals. scripts/edge.py builds the real reader.

import time

OPERATING, DEGRADED, STOPPED = "OPERATING", "DEGRADED", "STOPPED"

PIPELINE = ("kafka", "mongo", "processor", "restapi")
MONITORING = ("prometheus", "grafana", "loki", "alloy", "kafka-exporter", "mongodb-exporter")

# What each part going missing means, in the words of the runbook (section 2). Used in the findings below.
PIPELINE_MEANING = {
    "kafka": "Kafka is not ready: the edge keeps its events on disk and sends them when Kafka is back (make kafka-up if you stopped it)",
    "mongo": "MongoDB is not ready: nothing can be stored or read, Kafka keeps the events and the processor stores them when MongoDB is back (make mongo-up if you stopped it)",
    "processor": "no processor pod is ready: Kafka keeps the events, they are stored when a processor is ready again",
    "restapi": "no REST API pod is ready: the data cannot be read, storing is not affected",
}

SPOOL_FULL_SHARE = 0.95          # the spool counts as full from this share of its limit
STALL_SECONDS = 5.0              # the pause between the two readings of the number of stored flows


def pod_summary(pods_json):
    """From the JSON that 'kubectl get pods -o json' gives: {component: (ready pods, all pods)} for every component that has pods."""
    found = {}

    for pod in pods_json.get("items", []):
        labels = pod.get("metadata", {}).get("labels", {})
        name = labels.get("app.kubernetes.io/name")

        if not name or pod.get("metadata", {}).get("deletionTimestamp"):
            continue

        phase = pod.get("status", {}).get("phase")

        if phase in ("Succeeded", "Failed"):
            continue

        ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in pod.get("status", {}).get("conditions", []))
        have, total = found.get(name, (0, 0))
        found[name] = (have + (1 if ready else 0), total + 1)

    return found


def _plural(count, word):
    return f"{count} {word}" + ("" if count == 1 else "s")


def _ready_text(summary, names):
    return ", ".join(f"{name} {summary.get(name, (0, 0))[0]}/{summary.get(name, (0, 0))[1]}" for name in names)


def classify(sig):
    """Turn the signals into (verdict, findings). A finding is (level, text) with level "stopped", "degraded" or "unknown". Pure: no input or output."""
    findings = []
    edge = sig["edge_running"]
    numbers = sig.get("producer")
    waiting = int(numbers.get("producer_spool_events", 0)) if numbers else 0
    oldest = int(numbers.get("producer_spool_oldest_seconds", 0)) if numbers else 0
    path_ok = sig.get("probe") == "ok"

    if not edge:
        findings.append(("stopped", "the edge containers are not running, so no events are made. Start them:  make edge-up"))
    elif numbers is None:
        findings.append(("degraded", "the producer does not answer on this laptop (127.0.0.1:8001). It may be starting; if it stays like this:  make edge-logs"))
    else:
        limit = sig.get("spool_limit") or 200000

        if waiting >= SPOOL_FULL_SHARE * limit:
            findings.append(("stopped", f"the spool on the edge disk is full ({waiting} events): the producer waits and makes no new events, and nothing is dropped. "
                                         "It goes on by itself when the cloud takes events again"))

    # Where does the way to the cloud break?
    if edge:
        backlog = f"{_plural(waiting, 'event')} wait on the edge disk" + (f", the oldest for {oldest} s" if waiting else "") + ", and none is lost"

        if sig.get("probe") == "cloud":
            findings.append(("degraded", f"the tunnel works but the Kafka door of the cloud site does not answer: {backlog}. Look:  make diagnose"))
        elif sig.get("probe") == "tunnel":
            findings.append(("degraded", f"the tunnel does not carry traffic although the gateway answers outside it: {backlog}. Bring it up:  make tunnel-up"))
        elif sig.get("probe") == "outside":
            findings.append(("degraded", f"the gateway does not answer at all (your internet, your address, or the gateway machine): {backlog}"))
        elif sig.get("probe") is None:
            findings.append(("unknown", "the probe could not run, so it is not known where the way to the cloud breaks"))

        if numbers is not None and numbers.get("producer_breaker_open") == 1:
            findings.append(("degraded", "the circuit breaker of the shipper is open: only small trial batches are sent until Kafka confirms one (it closes by itself)"))

    pods = sig.get("pods")
    mongo_down = pods is not None and pods.get("mongo", (0, 0))[0] < 1

    # The REST API, through the tunnel (only meaningful when the way is open).
    if edge and path_ok:
        health, ready = sig.get("rest_health"), sig.get("rest_ready")

        if health != 200 and mongo_down:
            # Not ready without MongoDB: Kubernetes takes both REST pods out of service after about 30 seconds, so nothing answers on the node port.
            findings.append(("degraded", "the REST API does not answer through the tunnel: its pods are out of service while MongoDB is down, so the data cannot be read"))
        elif health != 200:
            findings.append(("degraded", "the REST API does not answer through the tunnel: the data cannot be read, storing events is not affected"))
        elif ready == 503:
            findings.append(("degraded", "the REST API is up but says MongoDB cannot be reached: events wait in Kafka until MongoDB is back"))
        elif ready is None:
            findings.append(("unknown", "the REST API's /ready did not answer"))

        stored = sig.get("stored_samples")

        if stored and len(stored) == 2 and stored[0] is not None and stored[1] is not None and stored[1] <= stored[0] and sig.get("expect_growth"):
            findings.append(("degraded", f"the producer is sending and Kafka confirms, but the number of stored flows did not grow in {STALL_SECONDS:.0f} seconds "
                                         f"({stored[0]} then {stored[1]}): the processor or MongoDB is stuck. Look:  make diagnose"))

    # Kubernetes: the pipeline, and the monitoring apart from it.
    if pods is None:
        findings.append(("unknown", "Kubernetes could not be asked (the SSH forward is closed or the cloud site is not there), so the pod checks were skipped. Try:  make admin-up"))
    else:
        for name in PIPELINE:
            if name == "restapi" and mongo_down:
                continue    # already explained by the MongoDB line: the REST pods are not ready without it

            if pods.get(name, (0, 0))[0] < 1:
                findings.append(("degraded", PIPELINE_MEANING[name]))

        down = []

        for name in MONITORING:
            ready, total = pods.get(name, (0, 0))

            if ready < 1 or ready < total:
                down.append(f"{name} {ready}/{total}")

        if down:
            findings.append(("degraded", "the monitoring is down or incomplete (" + ", ".join(down) + "): no alerts, no dashboards, no log search, and make alerts fails. The pipeline "
                                         "does not use it, so events still flow (design section 11). Bring it back:  make monitoring-up"))

    levels = [level for level, _ in findings]
    verdict = STOPPED if "stopped" in levels else DEGRADED if "degraded" in levels else OPERATING
    return verdict, findings


def collect(reader, sleep=time.sleep):
    """Ask every route once. The reader answers each question or says it cannot (None); a reader that raises is treated as 'could not ask'."""
    sig = {"edge_running": bool(reader.edge_running())}

    def ask(name, default=None):
        try:
            return getattr(reader, name)()
        except Exception:
            return default

    sig["spool_limit"] = ask("spool_limit", 200000)

    if not sig["edge_running"]:
        sig.update(handshake_age=None, probe=None, producer=None, rest_health=None, rest_ready=None)
        sig["pods"] = ask("pods")
        return sig

    sig["handshake_age"] = ask("handshake_age")
    sig["probe"] = ask("probe")
    sig["producer"] = ask("producer_numbers")
    path_ok = sig["probe"] == "ok"
    sig["rest_health"] = ask("rest_health") if path_ok else None
    sig["rest_ready"] = ask("rest_ready") if path_ok else None
    sig["pods"] = ask("pods")

    # The stored number, twice, only when the events are really flowing: the producer is making events, is connected, and has no big backlog.
    numbers = sig["producer"] or {}
    flowing = path_ok and numbers.get("producer_sending") == 1 and numbers.get("producer_kafka_connected") == 1 and numbers.get("producer_spool_events", 0) < 500
    sig["expect_growth"] = bool(flowing)
    sig["stored_samples"] = None

    if flowing:
        first = ask("stored")
        sleep(STALL_SECONDS)
        sig["stored_samples"] = [first, ask("stored")]

    return sig


def render(sig, verdict, findings, say, stamp, egress_line=None):
    """Print the table of signals, then the verdict and what it means. say() prints one line."""
    numbers = sig.get("producer")
    pods = sig.get("pods")
    age = sig.get("handshake_age")
    probe = {"ok": "OK: the tunnel carries traffic and the Kafka door of the cloud site answers", "cloud": "CLOUD SITE: the tunnel works, the Kafka door does not answer",
             "tunnel": "TUNNEL: the gateway answers outside the tunnel, nothing passes through it", "outside": "GATEWAY OR INTERNET: the gateway does not answer even outside the tunnel",
             None: "could not run"}[sig.get("probe")]

    def status(code):
        return "no answer" if code is None else str(code)

    rows = [("Edge containers", "both running" if sig["edge_running"] else "NOT RUNNING"),
            ("Tunnel handshake", ("%d seconds ago" % age) if age is not None else "none (the tunnel is down or never came up)"),
            ("Where it breaks (probe)", probe)]

    if numbers is None:
        rows.append(("Producer, its own numbers", "no answer"))
    else:
        waiting = int(numbers.get("producer_spool_events", 0))

        # The shipper opens its connection to Kafka only when events wait to be sent, so a producer that has finished its run (or has just been
        # restarted with nothing waiting) has none open. That is idle, not broken: only "no connection while events wait" is a NO.
        if numbers.get("producer_kafka_connected") == 1:
            connection = "yes"
        elif waiting == 0:
            connection = "no connection open now (nothing waits to be sent)"
        else:
            connection = "NO"

        rows.append(("Producer, its own numbers", f"connected to Kafka: {connection}, {waiting} events waiting on the edge disk, circuit breaker "
                     f"{'OPEN' if numbers.get('producer_breaker_open') == 1 else 'closed'}"))

    if sig.get("rest_health") is None and sig.get("rest_ready") is None and sig.get("probe") != "ok":
        rows.append(("REST API through the tunnel", "not asked (the way to the cloud is not open)"))
    else:
        rows.append(("REST API through the tunnel", f"/health {status(sig.get('rest_health'))}, /ready {status(sig.get('rest_ready'))}"))

    samples = sig.get("stored_samples")

    if samples:
        if samples[0] is None or samples[1] is None:
            rows.append(("Stored flows, read twice", "could not be read (the REST API or MongoDB does not answer)"))
        else:
            rows.append(("Stored flows, read twice", f"{samples[0]}, then {samples[1]} after {STALL_SECONDS:.0f} s" + (" (growing)" if samples[1] > samples[0] else "")))

    if pods is None:
        rows.append(("Pipeline pods", "not asked"))
        rows.append(("Monitoring pods", "not asked"))
    else:
        rows.append(("Pipeline pods (ready/all)", _ready_text(pods, PIPELINE)))
        rows.append(("Monitoring pods (ready/all)", _ready_text(pods, MONITORING)))

    if egress_line:
        rows.append(("Traffic through the tunnel", egress_line))

    say("HEALTH  " + stamp + "   (each signal is taken from outside the thing it watches; none of them needs Prometheus or Grafana)")
    say()
    width = max(len(name) for name, _ in rows)

    for name, value in rows:
        say(f"  {name:<{width}}  {value}")

    say()
    say("VERDICT: " + verdict + {OPERATING: " - every signal is fine.",
                                 DEGRADED: " - the pipeline still does its job and no event is lost, but not everything works:",
                                 STOPPED: " - the pipeline is not making or keeping events:"}[verdict])

    for level, text in findings:
        say(f"  {'?' if level == 'unknown' else '-'} {text}")

    if verdict == OPERATING and any(level == "unknown" for level, _ in findings):
        say("  (some signals could not be asked, see the lines with ? above)")


def parse_transfer(text):
    """The output of 'wg show wg0 transfer': one line per peer, 'key<TAB>bytes received<TAB>bytes sent'. Returns (received, sent) summed over the peers, or None."""
    received = sent = 0
    found = False

    for line in text.splitlines():
        parts = line.split()

        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            received += int(parts[1])
            sent += int(parts[2])
            found = True

    return (received, sent) if found else None


def human_bytes(count):
    for unit, size in (("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if count >= size:
            return f"{count / size:.1f} {unit}"

    return f"{count} bytes"


def egress_row(received, sent):
    """The traffic as one short row of make health. 'received' here is what the CLOUD SITE SENT (billed by AWS as data out to the internet); 'sent' is what
    the cloud site RECEIVED (free)."""
    return f"cloud to laptop (the cloud's data out, billed) {human_bytes(received)}, laptop to cloud (free) {human_bytes(sent)}"


def egress_share(received, sent, price_per_gb=0.09):
    """How much of the traffic is the billed direction, and what that would cost at the price of AWS's example if none of the free allowance were left."""
    total = received + sent
    share = (100.0 * received / total) if total else 0.0
    cost = received / (1000 ** 3) * price_per_gb

    return f"the billed direction is {share:.0f} percent of the traffic, about ${cost:.6f} at ${price_per_gb:.2f} per GB if none of the free allowance were left"


def egress_sentence(received, sent, price_per_gb=0.09):
    """The row and the share in one sentence."""
    return egress_row(received, sent) + "; " + egress_share(received, sent, price_per_gb)
