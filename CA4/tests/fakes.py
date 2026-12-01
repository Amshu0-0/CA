# A Kafka that stores what it is given, and that can be told to fail, for the tests of the shipper and of the whole path.
import copy
import random

from producer import SinkError


class FakeKafka:
    """Stores every event it receives in .log (in order). Can fail before storing (the tunnel is down), or fail AFTER storing (the confirmation is lost)."""

    def __init__(self, seed=None, fail_rate=0.0, lose_ack_rate=0.0):
        self.log = []
        self.opened = 0
        self.closed = 0
        self.fail_next = 0
        self.lose_ack_next = 0
        self.down = False
        self.random = random.Random(seed)
        self.fail_rate = fail_rate
        self.lose_ack_rate = lose_ack_rate

    def open(self):
        if self.down:
            raise SinkError("cannot connect: the tunnel is down")

        self.opened += 1
        return FakeSink(self)


class FakeSink:
    def __init__(self, kafka):
        self.kafka = kafka

    def deliver(self, events):
        kafka = self.kafka

        if kafka.down or kafka.fail_next > 0 or kafka.random.random() < kafka.fail_rate:
            kafka.fail_next = max(0, kafka.fail_next - 1)
            raise SinkError("the batch was not confirmed")

        kafka.log.extend(copy.deepcopy(events))

        if kafka.lose_ack_next > 0 or kafka.random.random() < kafka.lose_ack_rate:
            kafka.lose_ack_next = max(0, kafka.lose_ack_next - 1)
            raise SinkError("stored, but the confirmation was lost on the way")

    def close(self):
        self.kafka.closed += 1


class Clock:
    """A clock that only moves when told to, so the retry pauses can be tested without waiting."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now
