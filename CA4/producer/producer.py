# The producer of the edge site: it makes network flow events from the dataset, keeps them on disk until Kafka confirms them, and sends them to
# Kafka in the cloud through the WireGuard tunnel. It can also send one tagged test event (the smoke test, which runs inside the cluster).
#
# How it differs from the CA3 producer (the README lists every deviation):
#   1. It runs OUTSIDE the cluster, in Docker on a laptop, and reaches Kafka at the name in KAFKA_BROKER (kafka.ca4.internal:30092): the Kafka
#      door for the edge site, reachable only through the tunnel. The name is turned into an address by the tunnel container's hosts file, not
#      here, so no IP address is built into the program. Mutual TLS as before: it shows its client certificate, and it checks that the
#      certificate of Kafka names the name it connected to.
#   2. Every event is written to the spool (spool.py) before anything is sent, and leaves the spool only after Kafka confirmed it. A tunnel
#      outage therefore loses nothing: the events wait on the disk, and are sent when the tunnel is back (shipper.py).
#   3. Every event has a name that never changes: event_id = run id + sequence number. The same event sent twice is stored once in the cloud.
#   4. The numbers (/metrics) are served from the first second, not after the first connection to Kafka: the producer works when Kafka cannot
#      be reached, and the numbers say so (producer_kafka_connected, producer_spool_events).
#   5. A circuit breaker in the shipper (shipper.py): after three failures in a row only small trial batches are sent, and after the first one that
#      Kafka confirms the batches grow again, so a cloud that comes back is not hit with a full batch (producer_breaker_open, and two log lines).
#
# Settings come from environment variables (the file edge/generated/producer.env, made by "make edge-config"). A missing setting stops the
# program at once and names it. There is deliberately no way to turn TLS off.

import argparse
import csv
import json
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone

SERVICE = "producer"


# One log line = one JSON object on standard output. Extra fields are given as keyword arguments.
def log(level, message, **fields):
    record = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "level": level, "service": SERVICE, "msg": message}
    record.update(fields)
    print(json.dumps(record, separators=(",", ":"), default=str), flush=True)


def require(name):
    value = os.environ.get(name)

    if not value:
        sys.exit(f"missing required setting: {name}")

    return value


class Settings:
    """Every setting, read once, before anything connects."""

    def __init__(self, edge=True):
        self.broker = require("KAFKA_BROKER")
        self.topic = require("KAFKA_TOPIC")
        self.ssl_ca = require("KAFKA_SSL_CA_FILE")
        self.ssl_cert = require("KAFKA_SSL_CERT_FILE")
        self.ssl_key = require("KAFKA_SSL_KEY_FILE")
        self.csv_file = require("DATASET_FILE")
        self.site = os.environ.get("SITE_NAME", "edge")

        if edge:
            self.metrics_port = int(require("PRODUCER_METRICS_PORT"))
            self.run_id = require("EDGE_RUN_ID")
            self.total = int(os.environ.get("EDGE_EVENT_TOTAL", "0"))      # 0 = keep going until stopped
            self.rate = float(os.environ.get("EDGE_RATE", "20"))           # events per second
            self.spool_dir = os.environ.get("SPOOL_DIR", "/data")
            self.spool_max = int(os.environ.get("SPOOL_MAX_EVENTS", "200000"))
            self.batch = int(os.environ.get("SHIP_BATCH", "500"))


def load_rows(path):
    with open(path, newline="") as f:
        reader = csv.DictReader(f)

        # Some CICIDS2017 column names contain extra spaces. Remove those spaces so " Label" becomes "Label".
        reader.fieldnames = [name.strip() for name in reader.fieldnames]
        return list(reader)


def make_event(row, run_id, seq, site, now_ms):
    """A dataset row plus the fields that make it traceable: which run, which number, where it was made, and when."""
    event = dict(row)
    event["run_id"] = run_id
    event["seq"] = seq
    event["event_id"] = f"{run_id}-{seq:08d}"
    event["site"] = site
    event["edge_created_at"] = now_ms
    return event


class SinkError(Exception):
    """Some events were not confirmed by Kafka."""


class KafkaSink:
    """One connection to Kafka. deliver() returns only when Kafka confirmed every event of the batch, and raises otherwise."""

    def __init__(self, settings):
        # Imported here, so the logic around it can be tested without a Kafka library.
        from kafka import KafkaProducer

        self.topic = settings.topic

        # The settings are chosen for a link that can break: short waits (a dead tunnel is noticed in seconds, not after kafka-python's default of
        # 30 to 120 seconds) and no retries inside the library (the shipper retries from the spool, with a new connection and a pause).
        # acks=-1: Kafka confirms only after the broker has the message. Idempotence is off: it needs library retries, and the event_id does the job.
        self.producer = KafkaProducer(
            bootstrap_servers=settings.broker,
            security_protocol="SSL",
            ssl_cafile=settings.ssl_ca,
            ssl_certfile=settings.ssl_cert,
            ssl_keyfile=settings.ssl_key,
            ssl_check_hostname=True,
            acks=-1,
            retries=0,
            enable_idempotence=False,
            linger_ms=20,
            max_block_ms=5000,
            request_timeout_ms=8000,
            delivery_timeout_ms=15000,
            bootstrap_timeout_ms=5000,
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        )

    def deliver(self, events):
        futures = [self.producer.send(self.topic, key=event["event_id"], value=event) for event in events]
        self.producer.flush(timeout=20)
        bad = [future for future in futures if not (future.is_done and future.succeeded())]

        if bad:
            raise SinkError(f"{len(bad)} of {len(events)} events were not confirmed by Kafka: {bad[0].exception}")

    def send_one(self, event):
        """Send one event and wait for Kafka's answer, which says where it was stored (topic, partition, offset)."""
        return self.producer.send(self.topic, key=event["event_id"], value=event).get(timeout=15)

    def close(self):
        try:
            self.producer.close(timeout=2)
        except Exception:
            pass


def generate(spool, rows, settings, stop, on_made=None, clock=time.monotonic):
    """Make events at settings.rate per second and put them in the spool, until settings.total events exist (or forever when total is 0).
    Returns True when all events were made, False when it was stopped first. When the spool is full it waits: nothing is dropped."""
    made = spool.generated(settings.run_id)
    started = clock()
    base = made
    blocked = False

    while not stop.is_set():
        if settings.total and made >= settings.total:
            return True

        due = base + int((clock() - started) * settings.rate)

        if settings.total:
            due = min(due, settings.total)

        want = min(due - made, 500)

        if want <= 0:
            stop.wait(0.05)
            continue

        room = spool.room()

        if room < want:
            want = room

        if want <= 0:
            # The spool is full: wait, and do not "catch up" afterwards with a burst. Start the clock again from here.
            if not blocked:
                log("warning", "the spool is full: the producer waits until Kafka confirms events", waiting=spool.count(), limit=spool.max_events)

            blocked = True
            stop.wait(0.5)
            started, base = clock(), made
            continue

        blocked = False
        now_ms = int(time.time() * 1000)
        events = [make_event(rows[(seq - 1) % len(rows)], settings.run_id, seq, settings.site, now_ms) for seq in range(made + 1, made + want + 1)]
        spool.add(settings.run_id, events)
        made += want

        if on_made:
            on_made(want, blocked)

    return False


def main():
    settings = Settings(edge=True)

    # The numbers are imported here and served first, so Prometheus (in the cloud, through the tunnel) can read them whatever Kafka does.
    from prometheus_client import Counter, Gauge, Histogram, start_http_server

    made_total = Counter("producer_events_created_total", "Events made and written to the spool.")
    sent_total = Counter("producer_messages_sent_total", "Events that Kafka confirmed (and that left the spool).")
    errors_total = Counter("producer_send_errors_total", "Events in a batch that Kafka did not confirm (the tunnel is down, or Kafka does not answer). They are sent again.")
    flush_seconds = Histogram("producer_flush_seconds", "Seconds that Kafka took to confirm one batch.", buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
    sending = Gauge("producer_sending", "1 while the producer is making events, 0 when the run is finished.")
    connected = Gauge("producer_kafka_connected", "1 while the producer has a working connection to Kafka.")
    spool_events = Gauge("producer_spool_events", "Events on the edge disk that Kafka has not confirmed yet.")
    spool_oldest = Gauge("producer_spool_oldest_seconds", "Age in seconds of the oldest event that waits on the edge disk.")
    run_target = Gauge("producer_run_events_total", "How many events this run is meant to have (0 = no limit).")
    breaker_open = Gauge("producer_breaker_open", "1 while the circuit breaker of the shipper is open (3 or more failures in a row): only small trial batches are sent until Kafka confirms one.")

    sending.set(0)
    connected.set(0)
    breaker_open.set(0)
    run_target.set(settings.total)
    start_http_server(settings.metrics_port)

    # Imported after the settings check on purpose, like the other programs: a missing setting is always the first thing reported.
    from shipper import Shipper
    from spool import Spool

    os.makedirs(settings.spool_dir, exist_ok=True)
    spool = Spool(os.path.join(settings.spool_dir, "spool.db"), settings.spool_max)
    rows = load_rows(settings.csv_file)
    stop = threading.Event()

    def stop_now(signum, frame):
        stop.set()

    signal.signal(signal.SIGTERM, stop_now)
    signal.signal(signal.SIGINT, stop_now)

    def on_event(kind, **fields):
        if kind == "connected":
            connected.set(1)
            log("info", "connected to Kafka over TLS", broker=settings.broker, topic=settings.topic)
        elif kind == "confirmed":
            sent_total.inc(fields["count"])
            flush_seconds.observe(fields["seconds"])
        elif kind == "failed":
            connected.set(0)
            errors_total.inc(fields["count"])
            log("error", "Kafka did not confirm a batch: the events stay on the disk and are sent again", **fields)
        elif kind == "breaker_open":
            breaker_open.set(1)
            log("warning", "circuit breaker OPEN: " + str(fields["failures"]) + " failures in a row. The pauses grow up to 15 seconds, and each attempt after a pause is a trial of only "
                + str(fields["trial"]) + " events until Kafka confirms one. Nothing is dropped: the events stay on the disk.", **fields)
        elif kind == "breaker_closed":
            breaker_open.set(0)
            log("info", "circuit breaker CLOSED: Kafka confirmed the trial of " + str(fields["trial"]) + " events. The batches grow again (next " + str(fields["next_batch"])
                + "), so the cloud site is not hit with a full batch the moment it comes back.", **fields)

    shipper = Shipper(spool, lambda: KafkaSink(settings), batch_size=settings.batch, on_event=on_event)

    already = spool.generated(settings.run_id)
    log("info", "producer started", run_id=settings.run_id, total=settings.total, rate_per_s=settings.rate, site=settings.site, broker=settings.broker,
        topic=settings.topic, already_made=already, waiting_on_disk=spool.count(), rows_in_file=len(rows))

    sending.set(1 if not settings.total or already < settings.total else 0)
    shipping = threading.Thread(target=shipper.run, args=(stop,), name="shipper", daemon=True)
    shipping.start()

    finished = {"made": False}

    def make_all():
        done = generate(spool, rows, settings, stop, on_made=lambda n, blocked: made_total.inc(n))
        finished["made"] = done

        if done:
            sending.set(0)
            log("info", "all events of the run were made", run_id=settings.run_id, total=settings.total)

    making = threading.Thread(target=make_all, name="generator", daemon=True)
    making.start()

    announced = False

    # The main thread keeps the gauges current, and announces the end of the run. After the end it stays up (idle), so that the numbers stay
    # readable and Docker does not restart the container in a loop.
    while not stop.is_set():
        waiting = spool.count()
        spool_events.set(waiting)
        spool_oldest.set(spool.oldest_age())

        if finished["made"] and waiting == 0 and not announced:
            announced = True
            log("info", "run complete: every event was confirmed by Kafka", run_id=settings.run_id, events=settings.total)

        stop.wait(1.0)

    making.join(timeout=5)
    shipping.join(timeout=25)
    spool.close()
    log("info", "producer stopped", run_id=settings.run_id)


# Send ONE event that carries a unique trace_id, then report exactly where Kafka stored it. Used by the smoke test ("make smoke"), which runs
# this program as a Job inside the cluster. The event is a copy of the first row of the dataset, with the label SMOKE-TEST so that it can never
# be mistaken for real data.
def send_one_event(trace_id):
    settings = Settings(edge=False)
    event = make_event(load_rows(settings.csv_file)[0], "smoke", 1, "cloud", int(time.time() * 1000))
    event["event_id"] = f"smoke-{trace_id}"
    event["Label"] = "SMOKE-TEST"
    event["trace_id"] = trace_id

    sink = KafkaSink(settings)

    try:
        stored = sink.send_one(event)
    finally:
        sink.close()

    log("info", "sent", trace_id=trace_id, topic=stored.topic, partition=stored.partition, offset=stored.offset)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Make events from the dataset and send them to Kafka, or send one tagged test event.")
    parser.add_argument("--trace-id", help="send a single test event carrying this trace id, instead of running the edge producer")
    args = parser.parse_args()

    if args.trace_id:
        send_one_event(args.trace_id)
    else:
        main()
