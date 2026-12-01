# How the processor puts a batch of flows into MongoDB, so that the SAME flow arriving twice is stored ONCE.
#
# Why this exists (CA4): the edge site sends flows to Kafka through a tunnel that can break at any moment. A flow whose confirmation was lost on
# the way is sent again when the tunnel comes back, so Kafka may hold the same flow twice. The producer therefore gives every flow an
# "event_id" that it never changes (run name + sequence number, for example run-20261203-1-00000042), and this program uses it as the MongoDB
# "_id". MongoDB refuses a second document with the same _id (error 11000, "duplicate key"). That refusal is the whole trick:
#   - the first copy is stored,
#   - every later copy is counted as a duplicate and thrown away,
#   - nothing else in the batch is affected (ordered=False: one refused document does not stop the others).
# Any other error (MongoDB down, a rights error) is NOT swallowed: it is raised, the processor stops without committing the Kafka offsets,
# and Kafka hands the batch out again after the restart (the same behaviour as in CA3).
#
# A flow without an event_id (the smoke-test event) gets a MongoDB-made _id, as before, and cannot be recognised as a duplicate.
#
# The functions take the collection as an argument, so the tests can run them against an in-memory fake of MongoDB.

from pymongo.errors import BulkWriteError

DUPLICATE_KEY = 11000


def prepare(row):
    """Give the flow the _id that makes a second copy harmless. The row is changed in place and returned."""
    event_id = row.get("event_id")

    if event_id and "_id" not in row:
        row["_id"] = event_id

    return row


def ensure_indexes(collection):
    """The REST API counts the flows of one run (GET /runs/<run_id>), so the run name gets an index. Safe to repeat."""
    collection.create_index("run_id")


def store_batch(collection, rows):
    """Store the rows. Returns (stored, duplicates, which): how many were stored, how many were a second copy, and the positions (in rows)
    of the second copies, so the caller does not count them again in its own numbers. Raises for any problem that is not a duplicate."""
    documents = [prepare(row) for row in rows]

    if not documents:
        return 0, 0, set()

    try:
        collection.insert_many(documents, ordered=False)
        return len(documents), 0, set()
    except BulkWriteError as error:
        details = error.details or {}
        problems = details.get("writeErrors", [])

        # Anything that is not "this _id exists already" is a real failure.
        if details.get("writeConcernErrors") or any(problem.get("code") != DUPLICATE_KEY for problem in problems):
            raise

        return len(documents) - len(problems), len(problems), {problem["index"] for problem in problems}
