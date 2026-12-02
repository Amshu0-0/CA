# The failure drill of CA4, as a program (make drill-tunnel): cut the WireGuard tunnel, keep it down for a while, bring it back, and check that the
# cloud site holds every event of the run exactly once.
#
# What happens, in order:
#   1. Ready?       both edge containers run, the stack is ready, the tunnel has a fresh handshake, the probe says OK.
#   2. Warm-up      a NEW run starts (a name, a number of events, a rate). Events flow through the tunnel for a short while.
#   3. The cut      "wg-quick down wg0" inside the WireGuard container. The producer shares that container's network, so it keeps running: it keeps
#                   making events and keeps them on its disk (the spool). Every few seconds a line shows what the edge sees.
#   4. The restore  "wg-quick up wg0". The producer reconnects and sends what waited on the disk, oldest first.
#   5. The count    GET /runs/<run>?expected=N through the tunnel: complete only when the stored sequence numbers are exactly 1..N.
#
# This file has the logic. It talks to the world through a "site" object with a few methods (RealSite below: Docker, kubectl and Prometheus), so the
# tests can run the whole drill against a made-up site, in a fraction of a second (tests/test_drill.py).

import argparse
import json
import math
import time
from dataclasses import dataclass

import ca4lib as lib

ALERT = "EdgeSiteUnreachable"   # the Prometheus alert that must fire while the tunnel is down (observability/prometheus.yaml)
OUTAGE_MIN = 30                 # seconds; the alert needs about 20 (three scrapes of 5 s, then its own "for: 15s")
SETTLE = 15                     # seconds after the cut by which an event that was in flight has been confirmed or has failed
PROBE_AT = 10                   # seconds after the cut when the probe is asked where the connection breaks
SPOOL_LIMIT = 200_000           # the spool of the producer holds this many events (producer SPOOL_MAX_EVENTS); above it the producer waits
MAX_EVENTS = 1_000_000          # the most that GET /runs?expected=N accepts (restapi/runs.py MAX_EXPECTED)
WARMUP_EXTRA = 60               # how long the warm-up may take beyond --warmup before the drill gives up
ASK_ALERT_ATTEMPTS = 3          # failed questions to Prometheus before the drill stops asking
COUNT_CHECK = "The cloud site holds every event, exactly once"


@dataclass
class Plan:
    run_id: str
    rate: float = 20.0          # events per second
    outage: int = 180           # seconds the tunnel stays down (at least)
    warmup: int = 20            # seconds of normal traffic before the cut
    tail: int = 60              # seconds of traffic after the restore that the run must still cover (used to work out total)
    total: int = 0              # events of the run; 0 = worked out from the three times above
    sample: int = 5             # seconds between two lines of the timeline
    drain_timeout: int = 600    # seconds after the restore that the disk may take to empty
    verify_timeout: int = 90    # seconds the cloud may take to store the last events after the disk is empty

    def __post_init__(self):
        if self.outage < OUTAGE_MIN:
            raise ValueError(f"--outage must be at least {OUTAGE_MIN} seconds: the alert needs about 20 seconds to fire")

        if self.rate <= 0:
            raise ValueError("--rate must be above 0")

        if self.sample < 1:
            raise ValueError("the time between two samples must be at least 1 second")

        if self.total == 0:
            self.total = math.ceil(self.rate * (self.warmup + self.outage + self.tail))

        if self.total > MAX_EVENTS:
            raise ValueError(f"A run of {self.total} events is more than the REST check accepts ({MAX_EVENTS}). Use a lower --rate or --outage.")

        if self.rate * self.outage >= SPOOL_LIMIT:
            raise ValueError(f"{self.rate:g} events per second for {self.outage} seconds would fill the spool ({SPOOL_LIMIT} events): the producer would wait instead of keeping events. Use a lower --rate or --outage.")


# ---------------------------------------------------------------- what the edge sees at one moment

PHASES = {"warmup": "warm-up", "outage": "TUNNEL CUT", "recovery": "restored"}


def observe(site, phase, started, clock):
    """One look at the edge: the tunnel, the producer's own numbers. A number that cannot be read is None."""
    n = site.numbers() or {}

    return {
        "phase": phase,
        "t": clock() - started,
        "tunnel": site.tunnel_up(),
        "connected": n.get("producer_kafka_connected"),
        "spool": n.get("producer_spool_events"),
        "oldest": n.get("producer_spool_oldest_seconds"),
        "created": n.get("producer_events_created_total"),
        "confirmed": n.get("producer_messages_sent_total"),
        "sending": n.get("producer_sending"),
    }


def number(value):
    return "?" if value is None else f"{value:.0f}"


def describe(s, note=""):
    """One line of the timeline."""
    kafka = {1: "yes", 0: "no"}.get(s["connected"], "?")
    tunnel = "up  " if s["tunnel"] else "DOWN"

    return (f"  {PHASES[s['phase']]:<10} +{s['t']:>4.0f} s   tunnel {tunnel}   Kafka connected {kafka:<3}   events made {number(s['created']):>5}   "
            f"confirmed {number(s['confirmed']):>5}   on disk {number(s['spool']):>5} (oldest {number(s['oldest'])} s)" + (("   " + note) if note else ""))


# ---------------------------------------------------------------- the judgement (pure: no I/O)

def confirmed_early(marks):
    """How many events Kafka confirmed between the last look before the cut and the look 15 s after it (0 when the numbers could not be read).
    The tunnel goes down a moment after the last look (a docker exec takes a second or two), so some events are made, sent and confirmed in that gap:
    they left the disk because they were stored in the cloud, not because they were lost."""
    before, settled = marks.get("before_cut"), marks.get("settled")

    if before and settled and before["confirmed"] is not None and settled["confirmed"] is not None:
        return max(0, settled["confirmed"] - before["confirmed"])

    return 0


def judge(plan, marks, report, second_copies):
    """The checks of the drill, as a list of (name, ok, detail). ok is True, False, or None (could not be asked: counted as neither)."""
    before, settled, at_restore = marks.get("before_cut"), marks.get("settled"), marks.get("at_restore")
    checks = []

    cut = marks.get("cut_seen") is True
    checks.append(("The tunnel was really cut", cut, "after wg-quick down the WireGuard interface and its handshake were gone" if cut else "after wg-quick down the tunnel still showed a handshake"))

    noticed = marks.get("disconnected")
    checks.append(("The producer noticed that Kafka was gone", noticed is not None,
                   f"its Kafka connection was lost {noticed:.0f} s after the cut" if noticed is not None else "its Kafka connection never showed as lost"))

    verdict = (marks.get("probe") or {}).get("verdict")
    checks.append(("The probe pointed at the tunnel", None if marks.get("probe") is None else verdict == "tunnel",
                   f"verdict: {verdict}" if verdict else "the probe did not run"))

    if marks.get("alert_asked"):
        fired = marks.get("alert_fired")
        checks.append((f"The alert {ALERT} fired", fired is not None, f"firing {fired:.0f} s after the cut" if fired is not None else "it never showed as firing in Prometheus"))
    else:
        checks.append((f"The alert {ALERT} fired", None, "Prometheus could not be asked"))

    if before and at_restore and before["created"] is not None and at_restore["created"] is not None and at_restore["spool"] is not None:
        made_during = at_restore["created"] - before["created"]
        early = confirmed_early(marks)
        slack = math.ceil(plan.rate * 5) + 1
        kept = at_restore["spool"] >= made_during - early - slack
        explained = f"; {early:.0f} of them were confirmed by Kafka just before the cut took effect" if early > 0 else ""
        checks.append(("Events made during the outage were kept on the edge disk", kept,
                       f"{made_during:.0f} events were made between the last look before the cut and the restore{explained}; {at_restore['spool']:.0f} waited on the disk when it came back"))
    else:
        checks.append(("Events made during the outage were kept on the edge disk", None, "the producer's numbers could not be read"))

    if settled and at_restore and settled["confirmed"] is not None and at_restore["confirmed"] is not None:
        confirmed_meanwhile = at_restore["confirmed"] - settled["confirmed"]
        checks.append(("Kafka confirmed nothing while the tunnel was down", confirmed_meanwhile == 0, f"{confirmed_meanwhile:.0f} events were confirmed between {SETTLE} s after the cut and the restore"))
    else:
        checks.append(("Kafka confirmed nothing while the tunnel was down", None, "the producer's numbers could not be read"))

    checks.append(("The tunnel came back and the producer reconnected", marks.get("reconnected") is not None,
                   f"handshake {marks['handshake']:.0f} s and Kafka connection {marks['reconnected']:.0f} s after the restore" if marks.get("reconnected") is not None and marks.get("handshake") is not None
                   else "the producer did not reconnect in time"))

    drained = marks.get("drained")
    checks.append(("The edge disk emptied", drained is not None, f"empty {drained:.0f} s after the restore" if drained is not None else f"it still held events {plan.drain_timeout} s after the restore"))

    if marks.get("alert_fired") is not None:
        cleared = marks.get("alert_cleared")
        checks.append((f"The alert {ALERT} cleared again", cleared is not None, f"cleared {cleared:.0f} s after the restore" if cleared is not None else "it was still firing at the end"))

    if report is None:
        checks.append((COUNT_CHECK, False, "the REST API did not answer (GET /runs through the tunnel)"))
    else:
        detail = (f"stored {report.get('stored')} of {report.get('expected')}, missing {report.get('missing_count')}"
                  + (f" (first missing: {report.get('missing_first')})" if report.get("missing_count") else "")
                  + (f", {report.get('unexpected_count')} unexpected" if report.get("unexpected_count") else ""))
        checks.append((COUNT_CHECK, report.get("complete") is True, detail))

    if second_copies is not None and second_copies > 0:
        checks.append(("A second copy of an event was recognised and dropped, never stored twice", True,
                       f"the processor dropped {second_copies:.0f} second copies (events sent again because a confirmation was lost)"))
    elif second_copies is not None:
        # Nothing was sent twice, so this run did not use the rule that drops a second copy. It says so instead of claiming the rule was shown.
        checks.append(("No second copy arrived, so none had to be dropped", True,
                       "the processor dropped 0 second copies, so this run did not use the rule that drops them; the unit tests cover that rule"))

    return checks


def passed(checks):
    """The drill passes when no check failed and the count in the cloud was asked and answered yes."""
    count = [ok for name, ok, detail in checks if name == COUNT_CHECK]

    return all(ok is not False for name, ok, detail in checks) and count == [True]


# ---------------------------------------------------------------- the drill

def run_drill(site, plan, say, clock=time.monotonic, sleep=time.sleep):
    """Runs the five steps. Returns a dict: passed, checks, marks, timeline, report, second_copies, plan. A problem that stops the drill is a ca4lib.Fail."""
    timeline, marks = [], {}
    cut_done = restored = False
    asks_failed = 0

    def record(s, note=""):
        timeline.append(s)
        say(describe(s, note))

    say(f"Run {plan.run_id}: {plan.total} events at {plan.rate:g} per second. The tunnel is cut after {plan.warmup} s and stays down for {plan.outage} s.")
    say()

    # ------------------------------------------------------------ 1
    say("[1/5] Ready?")
    problems = site.preflight()

    if problems:
        raise lib.Fail("The drill cannot start:\n  - " + "\n  - ".join(problems))

    say("      both edge containers run, the stack is ready, the tunnel has a fresh handshake, the probe says OK")
    say()

    try:
        # -------------------------------------------------------- 2
        say("[2/5] Warm-up: a new run starts and events flow through the tunnel")
        site.start_run(plan)
        started = clock()

        while True:
            s = observe(site, "warmup", started, clock)
            record(s)

            if s["t"] >= plan.warmup and s["connected"] == 1 and (s["confirmed"] or 0) > 0:
                break

            if s["t"] >= plan.warmup + WARMUP_EXTRA:
                raise lib.Fail(f"After {s['t']:.0f} seconds the producer has not got an event through to Kafka. The drill needs a working tunnel first. Run:  make tunnel-status")

            sleep(plan.sample)

        duplicates_before = site.duplicates()
        s = observe(site, "warmup", started, clock)
        record(s, "last look before the cut")
        marks["before_cut"] = s
        say()

        # -------------------------------------------------------- 3
        say(f"[3/5] The cut: wg-quick down wg0  (the tunnel stays down for {plan.outage} seconds; the producer keeps running)")
        site.cut()
        cut_at = clock()
        cut_done = True
        probe_done = False

        while True:
            sleep(plan.sample)
            s = observe(site, "outage", cut_at, clock)
            note = ""

            if marks.get("cut_seen") is None and not s["tunnel"]:
                marks["cut_seen"] = True

            if marks.get("disconnected") is None and s["connected"] == 0:
                marks["disconnected"] = s["t"]

            if marks.get("settled") is None and s["t"] >= SETTLE:
                marks["settled"] = s

            if not probe_done and s["t"] >= PROBE_AT:
                probe_done = True
                marks["probe"] = site.probe()

                if marks["probe"]:
                    note = "probe: " + marks["probe"]["verdict"]

            if marks.get("alert_fired") is None and asks_failed < ASK_ALERT_ATTEMPTS:
                answer = site.alert_firing(ALERT)

                if answer is None:
                    asks_failed += 1
                else:
                    marks["alert_asked"] = True

                    if answer:
                        marks["alert_fired"] = s["t"]
                        note = (note + "   " if note else "") + f"ALERT {ALERT} FIRING"

            record(s, note)

            if s["t"] >= plan.outage:
                break

        marks["cut_seen"] = marks.get("cut_seen") is True
        marks["at_restore"] = s
        say()

        # -------------------------------------------------------- 4
        say("[4/5] The restore: wg-quick up wg0  (the producer reconnects and sends what waited on its disk, oldest first)")
        site.restore()
        restored_at = clock()
        restored = True
        marks["outage_seconds"] = restored_at - cut_at
        asks_failed = 0

        while True:
            sleep(plan.sample)
            s = observe(site, "recovery", restored_at, clock)
            notes = []

            if marks.get("handshake") is None and s["tunnel"]:
                marks["handshake"] = s["t"]

            if marks.get("reconnected") is None and s["connected"] == 1:
                marks["reconnected"] = s["t"]

            if marks.get("drained") is None and s["sending"] == 0 and s["spool"] == 0:
                marks["drained"] = s["t"]
                notes.append("the disk is empty")

            if marks.get("alert_fired") is not None and marks.get("alert_cleared") is None and asks_failed < ASK_ALERT_ATTEMPTS:
                answer = site.alert_firing(ALERT)

                if answer is None:
                    asks_failed += 1
                elif not answer:
                    marks["alert_cleared"] = s["t"]
                    notes.append(f"alert {ALERT} cleared")

            record(s, "   ".join(notes))
            alert_open = marks.get("alert_fired") is not None and marks.get("alert_cleared") is None and asks_failed < ASK_ALERT_ATTEMPTS

            if marks.get("drained") is not None and not alert_open:
                break

            if s["t"] >= plan.drain_timeout:
                break

        marks["final"] = s
        say()

        # -------------------------------------------------------- 5
        say("[5/5] The count: GET /runs/" + plan.run_id + "?expected=" + str(plan.total) + "  (through the tunnel, with the login)")
        waited = clock()
        report = site.report(plan)

        while not (report and report.get("complete")) and clock() - waited < plan.verify_timeout:
            sleep(3)
            report = site.report(plan)

        duplicates_after = site.duplicates()
        second_copies = None

        if duplicates_before is not None and duplicates_after is not None and duplicates_after >= duplicates_before:
            second_copies = duplicates_after - duplicates_before

        say("      " + (json.dumps(report) if report else "no answer from the REST API"))

    finally:
        if cut_done and not restored:
            try:
                site.restore()
                say()
                say("The drill stopped early. The tunnel was brought back up.")
            except lib.Fail as problem:
                say()
                say("THE TUNNEL IS STILL DOWN and could not be brought back by the drill (" + str(problem) + "). Bring it back with:  make tunnel-up")

    checks = judge(plan, marks, report, second_copies)
    ok = passed(checks)
    summarise(plan, marks, report, second_copies, checks, ok, say)

    return {"passed": ok, "checks": [{"name": n, "ok": o, "detail": d} for n, o, d in checks], "marks": marks, "timeline": timeline, "report": report,
            "second_copies": second_copies, "plan": plan.__dict__}


def summarise(plan, marks, report, second_copies, checks, ok, say):
    """The block at the end: the numbers that tell the story, then the checks, then one line."""
    before, at_restore, final = marks.get("before_cut"), marks.get("at_restore"), marks.get("final")
    say()
    say("WHAT HAPPENED")
    say(f"  the tunnel was down for     {marks.get('outage_seconds', 0):.0f} seconds")

    if marks.get("alert_fired") is not None:
        cleared = f", and cleared {marks['alert_cleared']:.0f} s after the restore" if marks.get("alert_cleared") is not None else ""
        say(f"  alert {ALERT}  fired {marks['alert_fired']:.0f} s after the cut{cleared}")

    if marks.get("probe"):
        say("  the probe said              " + marks["probe"]["sentence"])

    if before and at_restore and before["created"] is not None and at_restore["created"] is not None:
        # Events that Kafka confirmed between the last look before the cut and the moment the tunnel went down left the disk: they were not kept
        # there, and they are not in the number that waited. Say so, so that the two numbers on this line can be explained.
        made = at_restore["created"] - before["created"]
        early = confirmed_early(marks)

        if early > 0:
            say(f"  events made meanwhile       {made:.0f}  ({early:.0f} of them were confirmed by Kafka just before the cut took effect; at the end of the outage "
                f"{number(at_restore['spool'])} waited on the edge disk, the oldest for {number(at_restore['oldest'])} s)")
        else:
            say(f"  events made meanwhile       {made:.0f}  (all kept on the edge disk; at the end of the outage {number(at_restore['spool'])} waited there, the oldest for {number(at_restore['oldest'])} s)")

    if marks.get("reconnected") is not None:
        say(f"  after the restore           handshake after {number(marks.get('handshake'))} s, Kafka connection after {marks['reconnected']:.0f} s"
            + (f", edge disk empty after {marks['drained']:.0f} s" if marks.get("drained") is not None else ", edge disk NOT empty at the end"))
    else:
        say(f"  after the restore           the producer did NOT reconnect to Kafka within {plan.drain_timeout} seconds")

    if final and final["created"] is not None:
        say(f"  events made in the run      {final['created']:.0f} of {plan.total}")

    if second_copies is not None:
        say(f"  second copies dropped       {second_copies:.0f}  (at-least-once sending: an event whose confirmation was lost is sent again, and stored once)")

    if report:
        say(f"  the cloud site holds        {report.get('stored')} of {report.get('expected')} events, {report.get('missing_count')} missing")

    say()
    say("CHECKS")

    for name, good, detail in checks:
        say("  " + {True: "ok      ", False: "FAIL    ", None: "not asked"}[good].ljust(9) + " " + name + "   (" + detail + ")")

    say()

    if ok:
        say(f"RESULT: PASS - the tunnel was down for {marks.get('outage_seconds', 0):.0f} seconds, the edge kept every event on its disk, and after the restore the cloud site holds all {plan.total} events exactly once")
    else:
        failed = [name for name, good, detail in checks if good is False]
        say("RESULT: FAIL - " + ("; ".join(failed) if failed else "the count in the cloud could not be checked") + ". Read the lines above; the runbook says what to do (runbook.md, section 3).")


# ---------------------------------------------------------------- the real site: Docker, kubectl, Prometheus

class RealSite:
    """What the drill touches: the two edge containers (through docker), the stack (through kubectl), Prometheus, and the REST API through the tunnel."""

    def __init__(self):
        import edge

        self.edge = edge

    def preflight(self):
        if not lib.edge_running():
            return ["The edge containers are not both running. Start them with:  make edge-up"]

        problems = list(lib.stack_problems())

        if not self.tunnel_up():
            problems.append("The tunnel has no fresh WireGuard handshake. Run:  make tunnel-status")
        else:
            probe = self.probe()

            if probe is None:
                problems.append("The probe did not run. Run:  make tunnel-status")
            elif probe["verdict"] != "ok":
                problems.append(probe["sentence"])

        return problems

    def start_run(self, plan):
        self.edge.addresses()
        self.edge.cmd_run(argparse.Namespace(run=plan.run_id, new_run=False, total=plan.total, rate=plan.rate))

    def numbers(self):
        return self.edge.producer_numbers()

    def tunnel_up(self):
        age = self.edge.handshake_age()

        return age is not None and age < 180

    def cut(self):
        code, out, err = self.edge.exec_in(lib.EDGE_WG, "wg-quick", "down", "wg0")

        if code != 0:
            raise lib.Fail("wg-quick down wg0 failed in the WireGuard container: " + (err or out or "no message")[:300])

    def restore(self):
        code, out, err = self.edge.exec_in(lib.EDGE_WG, "wg-quick", "up", "wg0")

        if code != 0:
            raise lib.Fail("wg-quick up wg0 failed in the WireGuard container: " + (err or out or "no message")[:300])

    def probe(self):
        code, out, err = self.edge.exec_in(lib.EDGE_PRODUCER, "python", "probe.py", timeout=30)

        try:
            return json.loads(out.splitlines()[-1])
        except (ValueError, IndexError):
            return None

    def alert_firing(self, name):
        try:
            value = lib.prom_number('count(ALERTS{alertname="' + name + '",alertstate="firing"})')
        except lib.Fail:
            return None

        return value is not None and value > 0

    def report(self, plan):
        status, body = lib.rest_get_edge("/runs/" + plan.run_id + "?expected=" + str(plan.total))

        if status != 200:
            return None

        try:
            return json.loads(body)
        except ValueError:
            return None

    def duplicates(self):
        try:
            return lib.prom_number("sum(processor_duplicates_total)")
        except lib.Fail:
            return None
