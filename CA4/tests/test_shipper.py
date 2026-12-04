from fakes import Clock, FakeKafka
from shipper import Shipper
from spool import Spool


def event(seq):
    return {"run_id": "r", "seq": seq, "event_id": f"r-{seq:08d}"}


def filled(tmp_path, n):
    spool = Spool(tmp_path / "s.db")
    spool.add("r", [event(i) for i in range(1, n + 1)])
    return spool


def test_confirmed_events_leave_the_spool(tmp_path):
    spool, kafka = filled(tmp_path, 5), FakeKafka()
    shipper = Shipper(spool, kafka.open, batch_size=2)
    assert [shipper.ship_once(), shipper.ship_once(), shipper.ship_once(), shipper.ship_once()] == [2, 2, 1, 0]
    assert spool.count() == 0
    assert [e["seq"] for e in kafka.log] == [1, 2, 3, 4, 5]


def test_a_failed_batch_stays_in_the_spool_and_the_connection_is_replaced(tmp_path):
    spool, kafka, clock = filled(tmp_path, 3), FakeKafka(), Clock()
    kafka.fail_next = 1
    shipper = Shipper(spool, kafka.open, clock=clock, rng=lambda: 1.0)
    assert shipper.ship_once() == 0
    assert spool.count() == 3                       # nothing was lost
    assert kafka.closed == 1                        # the broken connection was thrown away
    clock.now += 100
    assert shipper.ship_once() == 3
    assert kafka.opened == 2                        # a new connection was made
    assert spool.count() == 0


def test_the_pauses_between_attempts_double_up_to_the_maximum(tmp_path):
    spool, kafka, clock = filled(tmp_path, 1), FakeKafka(), Clock()
    kafka.down = True
    shipper = Shipper(spool, kafka.open, backoff_first=1.0, backoff_max=15.0, clock=clock, rng=lambda: 1.0)
    pauses = []

    for _ in range(7):
        clock.now = max(clock.now, shipper.retry_at)
        before = clock.now
        shipper.ship_once()
        pauses.append(round(shipper.retry_at - before, 1))

    assert pauses == [1.0, 2.0, 4.0, 8.0, 15.0, 15.0, 15.0]
    assert spool.count() == 1


def test_no_attempt_is_made_before_the_pause_is_over(tmp_path):
    spool, kafka, clock = filled(tmp_path, 1), FakeKafka(), Clock()
    kafka.fail_next = 1
    shipper = Shipper(spool, kafka.open, backoff_first=10.0, clock=clock, rng=lambda: 1.0)
    shipper.ship_once()
    opened = kafka.opened
    clock.now += 5
    assert shipper.ship_once() == 0 and kafka.opened == opened      # too early: nothing tried
    clock.now += 6
    assert shipper.ship_once() == 1


def test_the_pause_is_randomised_between_half_and_all_of_it(tmp_path):
    spool, kafka, clock = filled(tmp_path, 1), FakeKafka(), Clock()
    kafka.down = True
    low = Shipper(spool, kafka.open, backoff_first=10.0, clock=clock, rng=lambda: 0.0)
    low.ship_once()
    assert low.retry_at - clock.now == 5.0


def test_a_lost_confirmation_means_a_second_copy_but_never_a_lost_event(tmp_path):
    spool, kafka, clock = filled(tmp_path, 4), FakeKafka(), Clock()
    kafka.lose_ack_next = 1
    shipper = Shipper(spool, kafka.open, clock=clock, rng=lambda: 1.0)
    assert shipper.ship_once() == 0                 # Kafka stored the 4 events, the program did not hear it
    clock.now += 100
    assert shipper.ship_once() == 4                 # so it sends them again
    assert [e["seq"] for e in kafka.log] == [1, 2, 3, 4, 1, 2, 3, 4]
    assert spool.count() == 0


def test_events_made_during_an_outage_are_all_sent_in_order_afterwards(tmp_path):
    spool, kafka, clock = Spool(tmp_path / "s.db"), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=50, clock=clock, rng=lambda: 1.0)
    kafka.down = True

    for start in range(1, 301, 100):                # 300 events are made while the tunnel is down
        spool.add("r", [event(i) for i in range(start, start + 100)])
        clock.now += 20
        assert shipper.ship_once() == 0

    assert spool.count() == 300
    kafka.down = False
    clock.now += 100
    sent = 0

    while spool.count():
        sent += shipper.ship_once()

    assert sent == 300
    assert [e["seq"] for e in kafka.log] == list(range(1, 301))


def test_the_failure_event_tells_how_many_events_it_concerns(tmp_path):
    spool, kafka, clock = filled(tmp_path, 3), FakeKafka(), Clock()
    kafka.down = True
    seen = []
    shipper = Shipper(spool, kafka.open, clock=clock, on_event=lambda kind, **f: seen.append((kind, f)))
    shipper.ship_once()
    assert seen[0][0] == "failed" and seen[0][1]["count"] == 3 and seen[0][1]["failures"] == 1


# ---------------------------------------------------------------- the circuit breaker (closed, open, half-open, slow start)

def fail_times(shipper, kafka, clock, times):
    """Make `times` attempts fail, moving the clock past each pause, and leave the clock at the end of the last pause."""
    kafka.down = True

    for _ in range(times):
        clock.now = max(clock.now, shipper.retry_at)
        shipper.ship_once()

    clock.now = max(clock.now, shipper.retry_at)


def test_two_failures_do_not_open_the_breaker_and_the_next_batch_is_full(tmp_path):
    spool, kafka, clock = filled(tmp_path, 100), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=100, clock=clock, rng=lambda: 1.0)
    fail_times(shipper, kafka, clock, 2)
    assert shipper.state == "closed"
    kafka.down = False
    assert shipper.ship_once() == 100               # a full batch: two failures are not an outage yet


def test_three_failures_open_the_breaker_and_the_attempt_after_the_pause_is_a_small_trial(tmp_path):
    spool, kafka, clock = filled(tmp_path, 100), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=100, clock=clock, rng=lambda: 1.0)
    kafka.down = True

    for _ in range(3):
        clock.now = max(clock.now, shipper.retry_at)
        shipper.ship_once()

    assert shipper.state == "open"                  # the pause after the third failure is running: nothing is sent
    clock.now = shipper.retry_at
    assert shipper.state == "half-open"             # the pause is over: the next attempt is the trial
    kafka.down = False
    assert shipper.ship_once() == 10                # ten events, not a hundred
    assert shipper.state == "closed"
    assert spool.count() == 90


def test_after_a_trial_the_batches_grow_by_four_up_to_the_full_size(tmp_path):
    spool, kafka, clock = filled(tmp_path, 1000), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=500, clock=clock, rng=lambda: 1.0)
    fail_times(shipper, kafka, clock, 3)
    kafka.down = False
    sizes = []

    while spool.count():
        sizes.append(shipper.ship_once())

    assert sizes == [10, 40, 160, 500, 290]         # the slow start: 10, 40, 160, then the full 500
    assert [e["seq"] for e in kafka.log] == list(range(1, 1001))      # in order, none lost, none twice


def test_a_failed_trial_keeps_the_breaker_open_and_the_next_trial_small(tmp_path):
    spool, kafka, clock = filled(tmp_path, 100), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=100, clock=clock, rng=lambda: 1.0)
    fail_times(shipper, kafka, clock, 3)
    kafka.down = False
    kafka.fail_next = 1                             # the cloud is back, but the first batch is still not confirmed
    assert shipper.ship_once() == 0
    assert shipper.state == "open"
    assert shipper.failures == 4
    clock.now = shipper.retry_at
    assert shipper.ship_once() == 10                # still a trial of ten, not a hundred
    assert spool.count() == 90


def test_the_breaker_reports_when_it_opens_and_when_it_closes_once_each(tmp_path):
    spool, kafka, clock = filled(tmp_path, 50), FakeKafka(), Clock()
    seen = []
    shipper = Shipper(spool, kafka.open, batch_size=50, clock=clock, rng=lambda: 1.0, on_event=lambda kind, **f: seen.append((kind, f)))
    fail_times(shipper, kafka, clock, 5)
    kafka.down = False
    shipper.ship_once()
    shipper.ship_once()
    kinds = [kind for kind, _ in seen]
    assert kinds.count("failed") == 5
    assert kinds.count("breaker_open") == 1
    assert kinds.count("breaker_closed") == 1
    opened = dict(seen)["breaker_open"]
    assert opened["failures"] == 3 and opened["trial"] == 10
    closed = dict(seen)["breaker_closed"]
    assert closed["after_failures"] == 5 and closed["trial"] == 10 and closed["next_batch"] == 40
    assert kinds.index("breaker_open") > kinds.index("failed")      # the third failure is reported first, then the breaker opens


def test_a_lost_confirmation_in_a_trial_still_loses_nothing(tmp_path):
    spool, kafka, clock = filled(tmp_path, 60), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=60, clock=clock, rng=lambda: 1.0)
    fail_times(shipper, kafka, clock, 3)
    kafka.down = False
    kafka.lose_ack_next = 1                         # Kafka stores the trial, but the answer is lost: the same ten are sent again
    assert shipper.ship_once() == 0
    clock.now = shipper.retry_at

    while spool.count():
        shipper.ship_once()
        clock.now += 20

    assert sorted(set(e["seq"] for e in kafka.log)) == list(range(1, 61))       # every event arrived
    assert [e["seq"] for e in kafka.log][:20] == list(range(1, 11)) * 2          # the trial's ten arrived twice: at-least-once, and the processor keeps one


def test_a_trial_is_never_bigger_than_the_batch_size(tmp_path):
    spool, kafka, clock = filled(tmp_path, 20), FakeKafka(), Clock()
    shipper = Shipper(spool, kafka.open, batch_size=4, trial_batch=10, clock=clock, rng=lambda: 1.0)
    fail_times(shipper, kafka, clock, 3)
    kafka.down = False
    assert shipper.ship_once() == 4
