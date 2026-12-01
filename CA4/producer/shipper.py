# The shipper: takes the oldest events out of the spool, gives them to Kafka, and removes them from the spool only when Kafka confirmed them.
#
# What it does when something goes wrong (the tunnel is cut, Kafka does not answer, the broker restarts):
#   - the events stay in the spool (nothing is removed without a confirmation),
#   - the connection is closed and thrown away, and a NEW one is made for the next attempt (a connection that broke in the middle of a batch is
#     not trusted again),
#   - it waits before the next attempt: 1 second, then 2, 4, 8, and at most 15 seconds, each time a random 50-100 percent of that (so two
#     programs that failed together do not try again at the same moment),
#   - the next attempt sends the same events again. If Kafka had stored some of them before the confirmation was lost, they are stored twice in
#     Kafka, and the processor throws the second copy away (event_id is the MongoDB _id, see processor/store.py). At-least-once sending plus
#     "the same event twice is stored once" is what makes the result exact.
#
# The connection to Kafka is given to this class as a function (open_sink), and an object that has deliver(events) and close(). So the
# tests run it with a fake that fails on command, and the real one (a KafkaProducer, in producer.py) is not needed to test the logic.

import random
import time


class Shipper:
    def __init__(self, spool, open_sink, batch_size=500, backoff_first=1.0, backoff_max=15.0, on_event=None,
                 clock=time.monotonic, rng=random.random):
        self.spool = spool
        self.open_sink = open_sink
        self.batch_size = batch_size
        self.backoff_first = backoff_first
        self.backoff_max = backoff_max
        self.on_event = on_event or (lambda kind, **fields: None)
        self.clock = clock
        self.rng = rng

        self.sink = None
        self.failures = 0
        self.retry_at = 0.0

    def ship_once(self):
        """One attempt to deliver the oldest events. Returns how many Kafka confirmed (0: nothing waits, it is not time yet, or the attempt failed)."""
        if self.clock() < self.retry_at:
            return 0

        items = self.spool.peek(self.batch_size)

        if not items:
            return 0

        started = self.clock()

        try:
            if self.sink is None:
                self.sink = self.open_sink()
                self.on_event("connected")

            self.sink.deliver([item.event for item in items])
        except Exception as error:
            self._failed(error, len(items))
            return 0

        self.spool.ack([item.id for item in items])
        self.failures = 0
        self.on_event("confirmed", count=len(items), seconds=self.clock() - started)
        return len(items)

    def _failed(self, error, count):
        if self.sink is not None:
            try:
                self.sink.close()
            except Exception:
                pass

            self.sink = None

        self.failures += 1
        delay = min(self.backoff_max, self.backoff_first * 2 ** (self.failures - 1)) * (0.5 + 0.5 * self.rng())
        self.retry_at = self.clock() + delay
        self.on_event("failed", count=count, error=error.__class__.__name__, detail=str(error)[:200], retry_in=round(delay, 1), failures=self.failures)

    def run(self, stop):
        """Ship until stop (a threading.Event) is set."""
        while not stop.is_set():
            if self.ship_once() == 0:
                stop.wait(0.2)

        if self.sink is not None:
            try:
                self.sink.close()
            except Exception:
                pass

            self.sink = None
