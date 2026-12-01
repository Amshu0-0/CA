# The answer to "did every event of this run arrive, exactly once?" (GET /runs/<run_id>?expected=N).
#
# The edge producer names every event run_id + sequence number (1, 2, 3 ... N) and stores both in the flow (fields "run_id" and "seq"). MongoDB
# keeps one document per event_id, so after a tunnel outage the check is plain arithmetic: the run is complete when the stored sequence numbers
# are exactly 1..N. This module counts them and lists the first missing ones, so a gap is easy to find.
# The function takes the collection as an argument, so the tests can run it against an in-memory fake of MongoDB.

MAX_EXPECTED = 1_000_000
LIST_LIMIT = 20


def run_report(collection, run_id, expected=None):
    """Returns a dict. expected is the number N of events the run was meant to have (a whole number), or None when it is not known."""
    sequences = sorted(
        document["seq"]
        for document in collection.find({"run_id": run_id}, {"seq": 1, "_id": 0})
        if isinstance(document.get("seq"), int)
    )

    report = {
        "run_id": run_id,
        "stored": len(sequences),
        "first_seq": sequences[0] if sequences else None,
        "last_seq": sequences[-1] if sequences else None,
        "distinct_seq": len(set(sequences)),
    }

    if expected is not None:
        present = set(sequences)
        missing = [number for number in range(1, expected + 1) if number not in present]

        report["expected"] = expected
        report["missing_count"] = len(missing)
        report["missing_first"] = missing[:LIST_LIMIT]
        report["unexpected_count"] = len([number for number in present if number < 1 or number > expected])

        # Complete = exactly the numbers 1..N, each stored once (one document per event_id makes "twice" impossible, but say so anyway).
        report["complete"] = (not missing and report["unexpected_count"] == 0 and report["stored"] == expected)

    return report
