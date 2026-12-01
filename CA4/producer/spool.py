# The spool: the edge producer's notebook on disk.
#
# Every event is written here FIRST, and removed only after Kafka has confirmed it. So when the tunnel to the cloud breaks, the events are not
# lost and not dropped: they wait in this file, and they are sent, oldest first, when the tunnel is back. A restart of the container changes
# nothing, because the file lives on a Docker volume.
#
# It is a small SQLite database (part of Python, nothing to install). Two tables:
#   events  one row per event that still waits for Kafka's confirmation: the event as JSON, in the order it was made.
#           event_id is UNIQUE, so making the same event twice (after a restart) stores it once.
#   meta    one counter per run: how many events of that run were made so far. It is changed in the same transaction as the events,
#           so after a crash the producer carries on with exactly the next number: no gap, no repeat.
#
# The spool is bounded (max_events). When it is full the generator waits (the source stops, nothing is thrown away): the choice for a source
# that can wait, like this dataset replay. A real sensor that cannot wait would need a drop rule; the README says so.

import json
import sqlite3
import threading
import time
from collections import namedtuple

Item = namedtuple("Item", "id event")


class SpoolFull(Exception):
    """There is no room for these events. Nothing was stored."""


class Spool:
    def __init__(self, path, max_events=200_000):
        self.max_events = max_events
        self._lock = threading.Lock()

        # isolation_level=None: autocommit, and the transactions below are written out by hand (BEGIN ... COMMIT), so it is clear where they are.
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)

        # WAL: a commit appends to a log file, which is fast and survives a crash. FULL: every commit is flushed to the disk before it returns.
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, "
                         "payload TEXT NOT NULL, created_at REAL NOT NULL)")
        self._db.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")

    def _count(self):
        return self._db.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    def count(self):
        """How many events wait for Kafka's confirmation."""
        with self._lock:
            return self._count()

    def room(self):
        with self._lock:
            return max(0, self.max_events - self._count())

    def oldest_age(self):
        """Seconds since the oldest waiting event was made (0 when nothing waits)."""
        with self._lock:
            oldest = self._db.execute("SELECT MIN(created_at) FROM events").fetchone()[0]

        return max(0.0, time.time() - oldest) if oldest else 0.0

    def generated(self, run_id):
        """How many events of this run were made so far (0 for a run that is new)."""
        with self._lock:
            row = self._db.execute("SELECT value FROM meta WHERE key = ?", ("generated:" + run_id,)).fetchone()

        return row[0] if row else 0

    def add(self, run_id, events):
        """Store the events and move the run's counter to the highest sequence number, in one transaction. Raises SpoolFull if they do not fit."""
        if not events:
            return

        with self._lock:
            if self._count() + len(events) > self.max_events:
                raise SpoolFull(f"{len(events)} events do not fit: {self._count()} wait, the limit is {self.max_events}")

            self._db.execute("BEGIN IMMEDIATE")

            try:
                now = time.time()

                for event in events:
                    self._db.execute("INSERT OR IGNORE INTO events (event_id, payload, created_at) VALUES (?, ?, ?)",
                                     (event["event_id"], json.dumps(event, separators=(",", ":")), now))

                self._db.execute("INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = max(value, excluded.value)",
                                 ("generated:" + run_id, max(event["seq"] for event in events)))
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def peek(self, limit):
        """The oldest waiting events (at most limit), still in the spool. Returns a list of Item(id, event)."""
        with self._lock:
            rows = self._db.execute("SELECT id, payload FROM events ORDER BY id LIMIT ?", (limit,)).fetchall()

        return [Item(row_id, json.loads(payload)) for row_id, payload in rows]

    def ack(self, ids):
        """Kafka confirmed these events: remove them from the spool."""
        ids = list(ids)

        if not ids:
            return

        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")

            try:
                self._db.executemany("DELETE FROM events WHERE id = ?", [(row_id,) for row_id in ids])
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def close(self):
        with self._lock:
            self._db.close()
