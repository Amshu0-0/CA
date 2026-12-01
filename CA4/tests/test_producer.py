import threading
from types import SimpleNamespace

import pytest

import producer
from fakes import Clock, FakeKafka
from shipper import Shipper
from spool import Spool

ROWS = [{"Label": "BENIGN", "Flow Duration": "1"}, {"Label": "Bot", "Flow Duration": "2"}, {"Label": "BENIGN", "Flow Duration": "3"}]


def settings(total, rate=10**9, run_id="run-t"):
    return SimpleNamespace(run_id=run_id, total=total, rate=rate, site="edge")


def test_an_event_carries_the_row_and_the_fields_that_make_it_traceable():
    event = producer.make_event(ROWS[1], "run-x", 42, "edge", 1700000000000)
    assert event["Label"] == "Bot" and event["Flow Duration"] == "2"
    assert event["run_id"] == "run-x" and event["seq"] == 42 and event["event_id"] == "run-x-00000042"
    assert event["site"] == "edge" and event["edge_created_at"] == 1700000000000
    assert "event_id" not in ROWS[1]                # the dataset row itself was not changed


def test_generate_makes_exactly_the_total_and_numbers_them_from_one(tmp_path):
    spool = Spool(tmp_path / "s.db")
    assert producer.generate(spool, ROWS, settings(1200), threading.Event()) is True
    seqs = [i.event["seq"] for i in spool.peek(5000)]
    assert seqs == list(range(1, 1201))
    assert spool.generated("run-t") == 1200


def test_the_rows_of_the_file_are_replayed_in_a_circle(tmp_path):
    spool = Spool(tmp_path / "s.db")
    producer.generate(spool, ROWS, settings(7), threading.Event())
    assert [i.event["Label"] for i in spool.peek(10)] == ["BENIGN", "Bot", "BENIGN", "BENIGN", "Bot", "BENIGN", "BENIGN"]


def test_after_a_restart_generation_continues_with_the_next_number(tmp_path):
    spool = Spool(tmp_path / "s.db")
    producer.generate(spool, ROWS, settings(300), threading.Event())
    spool.close()
    again = Spool(tmp_path / "s.db")
    assert producer.generate(again, ROWS, settings(500), threading.Event()) is True
    assert [i.event["seq"] for i in again.peek(1000)] == list(range(1, 501))      # no gap, no repeat


def test_after_a_restart_events_that_Kafka_already_confirmed_are_not_made_again(tmp_path):
    spool = Spool(tmp_path / "s.db")
    producer.generate(spool, ROWS, settings(300), threading.Event())
    spool.ack([item.id for item in spool.peek(1000)])        # all 300 were confirmed and left the spool
    spool.close()
    again = Spool(tmp_path / "s.db")
    producer.generate(again, ROWS, settings(500), threading.Event())
    assert [i.event["seq"] for i in again.peek(1000)] == list(range(301, 501))


def test_a_run_that_is_complete_is_not_made_again(tmp_path):
    spool = Spool(tmp_path / "s.db")
    producer.generate(spool, ROWS, settings(50), threading.Event())
    assert producer.generate(spool, ROWS, settings(50), threading.Event()) is True
    assert spool.count() == 50


def test_the_rate_is_respected():
    clock = Clock()
    made = []

    class Counting:
        max_events = 10**9
        def __init__(self): self.n = 0
        def generated(self, run): return self.n
        def room(self): return 10**9
        def count(self): return 0
        def add(self, run, events): self.n += len(events); made.append((clock.now, len(events)))

    stop = threading.Event()

    class StopAfter(threading.Event):
        def wait(self, timeout=None):
            clock.now += timeout or 0.05
            if clock.now > 1000.0 + 10:
                self.set()
            return self.is_set()

    stop = StopAfter()
    spool = Counting()
    producer.generate(spool, ROWS, settings(0, rate=20), stop, clock=clock)
    assert 195 <= spool.n <= 205                    # 10 seconds at 20 per second


def test_a_full_spool_stops_the_source_and_nothing_is_dropped(tmp_path):
    spool = Spool(tmp_path / "s.db", max_events=100)
    waits = {"n": 0}

    class Stopper(threading.Event):
        def wait(self, timeout=None):
            waits["n"] += 1
            if waits["n"] > 3:
                self.set()
            return self.is_set()

    assert producer.generate(spool, ROWS, settings(1000), Stopper()) is False
    assert spool.count() == 100                      # it stopped at the limit
    assert spool.generated("run-t") == 100           # and counted exactly what it made


def test_a_missing_setting_stops_the_program_and_names_it(monkeypatch):
    for name in ("KAFKA_BROKER", "KAFKA_TOPIC", "KAFKA_SSL_CA_FILE", "KAFKA_SSL_CERT_FILE", "KAFKA_SSL_KEY_FILE", "DATASET_FILE"):
        monkeypatch.setenv(name, "x")

    monkeypatch.delenv("EDGE_RUN_ID", raising=False)
    monkeypatch.setenv("PRODUCER_METRICS_PORT", "8001")

    with pytest.raises(SystemExit) as stopped:
        producer.Settings(edge=True)

    assert "EDGE_RUN_ID" in str(stopped.value)


def test_the_whole_edge_path_ends_exact_with_failures_and_lost_confirmations(tmp_path):
    """The central claim: whatever the tunnel does, the run ends with every event stored once (spool + retries + the duplicate rule)."""
    import mongomock

    from runs import run_report
    from store import store_batch

    spool, clock = Spool(tmp_path / "s.db"), Clock()
    kafka = FakeKafka(seed=7, fail_rate=0.35, lose_ack_rate=0.25)
    shipper = Shipper(spool, kafka.open, batch_size=40, backoff_first=0.0, backoff_max=0.0, clock=clock)
    total = 1000
    producer.generate(spool, ROWS, settings(total), threading.Event())
    rounds = 0

    while spool.count() and rounds < 5000:
        shipper.ship_once()
        rounds += 1

    assert spool.count() == 0, "the spool did not drain"
    assert len(kafka.log) > total                    # lost confirmations made second copies

    collection = mongomock.MongoClient().db.flows
    stored = duplicates = 0

    for start in range(0, len(kafka.log), 100):      # the processor reads Kafka in batches
        s, d, _ = store_batch(collection, [dict(e) for e in kafka.log[start:start + 100]])
        stored, duplicates = stored + s, duplicates + d

    report = run_report(collection, "run-t", total)
    assert report["complete"] is True and report["stored"] == total and report["missing_count"] == 0
    assert stored == total and duplicates == len(kafka.log) - total and duplicates > 0
