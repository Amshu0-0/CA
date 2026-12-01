import mongomock
import pytest
from pymongo.errors import BulkWriteError

from runs import run_report
from store import ensure_indexes, store_batch


def flows():
    collection = mongomock.MongoClient().db.flows
    ensure_indexes(collection)
    return collection


def row(seq, run="r", **more):
    return {"event_id": f"{run}-{seq:08d}", "run_id": run, "seq": seq, **more}


def test_a_new_flow_is_stored_and_its_event_id_becomes_the_id():
    collection = flows()
    assert store_batch(collection, [row(1)]) == (1, 0, set())
    assert collection.find_one({"seq": 1})["_id"] == "r-00000001"


def test_the_same_flow_twice_is_stored_once_and_the_second_copy_is_pointed_out():
    collection = flows()
    stored, duplicates, which = store_batch(collection, [row(1), row(2), row(1)])
    assert (stored, duplicates, which) == (2, 1, {2})
    assert store_batch(collection, [row(2), row(3)]) == (1, 1, {0})
    assert collection.count_documents({}) == 3


def test_a_flow_without_an_event_id_still_works_and_is_never_a_duplicate():
    collection = flows()
    assert store_batch(collection, [{"trace_id": "t"}, {"trace_id": "t"}]) == (2, 0, set())


def test_an_empty_batch_is_nothing():
    assert store_batch(flows(), []) == (0, 0, set())


def test_a_real_database_error_is_not_swallowed():
    class Broken:
        def insert_many(self, documents, ordered):
            raise BulkWriteError({"writeErrors": [{"index": 0, "code": 121, "errmsg": "document failed validation"}], "writeConcernErrors": []})

    with pytest.raises(BulkWriteError):
        store_batch(Broken(), [row(1)])


def test_a_mix_of_duplicate_and_real_errors_is_raised():
    class Mixed:
        def insert_many(self, documents, ordered):
            raise BulkWriteError({"writeErrors": [{"index": 0, "code": 11000}, {"index": 1, "code": 121}], "writeConcernErrors": []})

    with pytest.raises(BulkWriteError):
        store_batch(Mixed(), [row(1), row(2)])


def test_a_connection_error_is_not_swallowed():
    class Down:
        def insert_many(self, documents, ordered):
            raise ConnectionError("mongo is down")

    with pytest.raises(ConnectionError):
        store_batch(Down(), [row(1)])


def test_the_run_report_says_complete_only_for_exactly_one_to_n():
    collection = flows()
    store_batch(collection, [row(i) for i in range(1, 11)])
    assert run_report(collection, "r", 10)["complete"] is True
    assert run_report(collection, "r", 11)["complete"] is False and run_report(collection, "r", 11)["missing_first"] == [11]


def test_the_run_report_lists_the_first_missing_numbers_and_counts_them_all():
    collection = flows()
    store_batch(collection, [row(i) for i in range(1, 101) if i % 10 != 0])
    report = run_report(collection, "r", 100)
    assert report["stored"] == 90 and report["missing_count"] == 10 and report["missing_first"] == [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
    assert report["complete"] is False


def test_the_report_counts_the_events_of_one_run_only():
    collection = flows()
    store_batch(collection, [row(1, "a"), row(2, "a"), row(1, "b")])
    assert run_report(collection, "a")["stored"] == 2 and run_report(collection, "b")["stored"] == 1
    assert run_report(collection, "none") == {"run_id": "none", "stored": 0, "first_seq": None, "last_seq": None, "distinct_seq": 0}


def test_an_event_outside_one_to_n_makes_the_run_incomplete():
    collection = flows()
    store_batch(collection, [row(i) for i in range(1, 6)] + [row(9)])
    report = run_report(collection, "r", 5)
    assert report["unexpected_count"] == 1 and report["complete"] is False
