import pytest

from spool import Spool, SpoolFull


def event(seq, run="r"):
    return {"run_id": run, "seq": seq, "event_id": f"{run}-{seq:08d}", "Label": "BENIGN"}


def test_events_wait_until_acknowledged_and_come_out_oldest_first(tmp_path):
    spool = Spool(tmp_path / "s.db")
    spool.add("r", [event(1), event(2), event(3)])
    items = spool.peek(2)
    assert [i.event["seq"] for i in items] == [1, 2]
    assert spool.count() == 3                       # peeking removes nothing
    spool.ack([i.id for i in items])
    assert [i.event["seq"] for i in spool.peek(10)] == [3]


def test_the_spool_survives_a_restart_of_the_program(tmp_path):
    first = Spool(tmp_path / "s.db")
    first.add("r", [event(1), event(2)])
    first.close()
    second = Spool(tmp_path / "s.db")
    assert second.count() == 2
    assert second.generated("r") == 2


def test_the_counter_moves_with_the_events_so_a_restart_continues_without_gap_or_repeat(tmp_path):
    spool = Spool(tmp_path / "s.db")
    assert spool.generated("r") == 0
    spool.add("r", [event(1), event(2), event(3)])
    assert spool.generated("r") == 3
    spool.add("r", [event(4)])
    assert spool.generated("r") == 4
    assert spool.generated("other-run") == 0


def test_the_same_event_made_twice_is_stored_once(tmp_path):
    spool = Spool(tmp_path / "s.db")
    spool.add("r", [event(1), event(2)])
    spool.add("r", [event(2), event(3)])
    assert [i.event["seq"] for i in spool.peek(10)] == [1, 2, 3]


def test_a_full_spool_refuses_and_stores_nothing(tmp_path):
    spool = Spool(tmp_path / "s.db", max_events=3)
    spool.add("r", [event(1), event(2)])

    with pytest.raises(SpoolFull):
        spool.add("r", [event(3), event(4)])

    assert spool.count() == 2
    assert spool.generated("r") == 2              # the counter did not move either
    assert spool.room() == 1


def test_oldest_age_is_zero_when_empty_and_grows_when_not(tmp_path):
    spool = Spool(tmp_path / "s.db")
    assert spool.oldest_age() == 0.0
    spool.add("r", [event(1)])
    assert spool.oldest_age() >= 0.0
    spool.ack([i.id for i in spool.peek(5)])
    assert spool.oldest_age() == 0.0


def test_runs_do_not_disturb_each_other(tmp_path):
    spool = Spool(tmp_path / "s.db")
    spool.add("a", [event(1, "a"), event(2, "a")])
    spool.add("b", [event(1, "b")])
    assert spool.generated("a") == 2 and spool.generated("b") == 1
    assert spool.count() == 3
