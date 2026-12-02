# The failure drill (scripts/drilllib.py) run against a made-up edge and cloud: a clock that only moves when the drill sleeps, a spool that fills while
# the tunnel is down and empties after it comes back, an alert that fires and clears, and a MongoDB (mongomock) that the real run_report counts.
# The whole drill takes a fraction of a second here instead of ten minutes.
import subprocess
import sys
from pathlib import Path

import mongomock
import pytest

import ca4lib as lib
import drilllib
import edge
from runs import MAX_EXPECTED, run_report

ROOT = Path(__file__).resolve().parent.parent


class FakeSite:
    """One second per step. The producer makes plan.rate events per second. They go to the spool; while the tunnel is up and the producer is
    connected, up to ship_rate events per second leave the spool, are confirmed, and are stored in the (fake) MongoDB."""

    def __init__(self, ship_rate=400, fail_delay=8, reconnect_delay=6, alert_delay=20, clear_delay=5, handshake_delay=2, drop_while_down=False,
                 never_reconnect=False, alert_answer="real", metrics_down=False, lose=0, copies_after_restore=3, problems=None, explode_in_outage=False):
        self.now = 0.0
        self.plan = None
        self.started_at = None
        self.created = self.confirmed = self.spool = 0
        self.tunnel = True
        self.up_for, self.down_for = 10_000, 0
        self.connected = 0
        self.was_cut = False
        self.alert_on = False
        self.duplicates_seen = 0
        self.log = []
        self.ship_rate, self.fail_delay, self.reconnect_delay = ship_rate, fail_delay, reconnect_delay
        self.alert_delay, self.clear_delay, self.handshake_delay = alert_delay, clear_delay, handshake_delay
        self.drop_while_down, self.never_reconnect, self.alert_answer = drop_while_down, never_reconnect, alert_answer
        self.metrics_down, self.lose, self.copies_after_restore = metrics_down, lose, copies_after_restore
        self.problems, self.explode_in_outage = problems or [], explode_in_outage

    # --- time
    def clock(self):
        return self.now

    def sleep(self, seconds):
        for _ in range(int(seconds)):
            self.now += 1
            self.step()

    def step(self):
        if self.plan and self.started_at is not None and self.created < self.plan.total:
            made = min(int(self.plan.rate), self.plan.total - self.created)
            self.created += made

            if self.tunnel or not self.drop_while_down:
                self.spool += made

        self.up_for, self.down_for = (self.up_for + 1, 0) if self.tunnel else (0, self.down_for + 1)

        if self.started_at is not None and self.now - self.started_at >= 2 and self.tunnel and self.up_for >= (self.reconnect_delay if self.was_cut else 0):
            if not (self.was_cut and self.never_reconnect):
                self.connected = 1

        if not self.tunnel and self.down_for >= self.fail_delay:
            self.connected = 0

        if self.connected and self.tunnel:
            shipped = min(self.spool, self.ship_rate)
            self.spool -= shipped
            self.confirmed += shipped

        if not self.tunnel and self.down_for >= self.alert_delay:
            self.alert_on = True
        elif self.tunnel and self.up_for >= self.clear_delay:
            self.alert_on = False

    # --- the site interface
    def preflight(self):
        return self.problems

    def start_run(self, plan):
        self.plan, self.started_at = plan, self.now
        self.log.append("start_run")

    def numbers(self):
        if self.metrics_down:
            return None

        return {"producer_kafka_connected": self.connected, "producer_spool_events": self.spool, "producer_spool_oldest_seconds": self.down_for if self.spool else 0,
                "producer_events_created_total": self.created, "producer_messages_sent_total": self.confirmed, "producer_run_events_total": self.plan.total,
                "producer_sending": 1 if self.created < self.plan.total else 0}

    def tunnel_up(self):
        return self.tunnel and self.up_for >= self.handshake_delay

    def cut(self):
        self.tunnel, self.was_cut = False, True
        self.log.append("cut")

    def restore(self):
        self.tunnel = True
        self.duplicates_seen += self.copies_after_restore
        self.log.append("restore")

    def probe(self):
        verdict = "tunnel" if not self.tunnel else "ok"
        return {"verdict": verdict, "checks": {}, "sentence": verdict.upper() + ": made-up sentence"}

    def alert_firing(self, name):
        if self.explode_in_outage and not self.tunnel:
            raise RuntimeError("boom")

        if self.alert_answer == "unreachable":
            return None

        if self.alert_answer == "never":
            return False

        return self.alert_on

    def report(self, plan):
        collection = mongomock.MongoClient().db.flows
        stored = max(0, self.confirmed - self.lose)
        collection.insert_many([{"_id": f"{plan.run_id}-{seq:08d}", "run_id": plan.run_id, "seq": seq} for seq in range(1, stored + 1)])

        return run_report(collection, plan.run_id, plan.total)

    def duplicates(self):
        return float(self.duplicates_seen)


def drill(site=None, **plan_options):
    site = site or FakeSite()
    plan = drilllib.Plan(run_id="drill-test", **plan_options)
    lines = []

    def say(text=""):
        lines.append(text)

    result = drilllib.run_drill(site, plan, say, clock=site.clock, sleep=site.sleep)

    return site, plan, result, lines


def verdicts(result):
    return {check["name"]: check["ok"] for check in result["checks"]}


# ---- a drill without a fault

def test_a_clean_drill_passes_and_the_cloud_holds_every_event():
    site, plan, result, lines = drill()
    assert result["passed"] is True
    assert result["report"]["complete"] is True and result["report"]["stored"] == plan.total
    assert result["report"]["missing_count"] == 0
    assert lines[-1].startswith("RESULT: PASS")


def test_the_run_is_long_enough_to_cover_the_outage_and_some_traffic_after_it():
    plan = drilllib.Plan(run_id="x")
    assert plan.total == 20 * (20 + 180 + 60) == 5200


def test_the_tunnel_is_cut_once_and_restored_once_in_that_order():
    site, plan, result, lines = drill()
    assert site.log == ["start_run", "cut", "restore"]
    assert site.tunnel is True


def test_the_tunnel_stays_down_at_least_as_long_as_planned():
    site, plan, result, lines = drill(outage=90)
    assert 90 <= result["marks"]["outage_seconds"] < 90 + plan.sample + 1


def test_events_pile_up_on_the_disk_during_the_outage_and_the_disk_empties_afterwards():
    site, plan, result, lines = drill(outage=120)
    outage = [s for s in result["timeline"] if s["phase"] == "outage"]
    spools = [s["spool"] for s in outage]
    assert spools == sorted(spools) and spools[-1] >= 20 * 100         # grows all the time, about rate x seconds
    assert all(s["confirmed"] == outage[2]["confirmed"] for s in outage[2:])   # Kafka confirms nothing once the cut has settled
    assert result["marks"]["drained"] is not None and result["timeline"][-1]["spool"] == 0


def test_the_alert_fires_while_the_tunnel_is_down_and_clears_after_the_restore():
    site, plan, result, lines = drill()
    assert 15 <= result["marks"]["alert_fired"] <= 30
    assert result["marks"]["alert_cleared"] is not None and result["marks"]["alert_cleared"] <= 15
    assert verdicts(result)["The alert EdgeSiteUnreachable cleared again"] is True


def test_the_probe_names_the_tunnel_and_the_producer_notices_the_loss_of_kafka():
    site, plan, result, lines = drill()
    assert result["marks"]["probe"]["verdict"] == "tunnel"
    assert 5 <= result["marks"]["disconnected"] <= 15


def test_second_copies_that_the_processor_dropped_are_counted_and_do_not_fail_the_drill():
    site, plan, result, lines = drill(FakeSite(copies_after_restore=7))
    assert result["second_copies"] == 7 and result["passed"] is True
    assert any("dropped 7 second copies" in c["detail"] for c in result["checks"])


def test_a_run_with_second_copies_names_the_check_after_the_rule_that_dropped_them():
    site, plan, result, lines = drill(FakeSite(copies_after_restore=7))
    v = verdicts(result)
    assert v["A second copy of an event was recognised and dropped, never stored twice"] is True
    assert "No second copy arrived, so none had to be dropped" not in v


def test_a_run_without_any_second_copy_says_so_instead_of_claiming_the_rule_was_shown():
    site, plan, result, lines = drill(FakeSite(copies_after_restore=0))
    v = verdicts(result)
    assert result["second_copies"] == 0 and result["passed"] is True
    assert v["No second copy arrived, so none had to be dropped"] is True
    assert "A second copy of an event was recognised and dropped, never stored twice" not in v
    detail = [c["detail"] for c in result["checks"] if c["name"].startswith("No second copy")][0]
    assert "dropped 0 second copies" in detail and "did not use the rule" in detail


def test_when_the_second_copies_could_not_be_counted_there_is_no_check_about_them():
    site = FakeSite()
    site.duplicates = lambda: None
    site, plan, result, lines = drill(site)
    assert result["second_copies"] is None and result["passed"] is True
    assert not any("second copy" in c["name"].lower() for c in result["checks"])


def test_a_slow_cloud_gets_time_to_store_the_last_events_before_the_count():
    site, plan, result, lines = drill(FakeSite(ship_rate=60), outage=60)
    assert result["passed"] is True and result["report"]["stored"] == plan.total


def test_the_disk_counts_as_empty_only_when_it_is_empty_not_when_the_last_event_was_made():
    site, plan, result, lines = drill(FakeSite(ship_rate=30), outage=60)
    last = result["timeline"][-1]
    assert last["spool"] == 0 and last["t"] == result["marks"]["drained"]
    assert any(s["spool"] and s["sending"] == 0 for s in result["timeline"] if s["phase"] == "recovery")     # all made, still waiting on the disk


def test_the_drill_waits_for_the_alert_to_clear_even_after_the_disk_is_empty():
    site, plan, result, lines = drill(FakeSite(clear_delay=80), outage=60)
    assert result["marks"]["drained"] < 80 <= result["marks"]["alert_cleared"] <= 85
    assert verdicts(result)["The alert EdgeSiteUnreachable cleared again"] is True


# ---- faults: the drill must say FAIL, and say why

def test_events_that_are_not_kept_on_the_disk_fail_the_drill_and_the_count():
    site, plan, result, lines = drill(FakeSite(drop_while_down=True), outage=60, verify_timeout=6)
    v = verdicts(result)
    assert result["passed"] is False
    assert v["Events made during the outage were kept on the edge disk"] is False
    assert v["The cloud site holds every event, exactly once"] is False
    assert result["report"]["missing_count"] > 0 and lines[-1].startswith("RESULT: FAIL")
    assert "first missing" in [c for c in result["checks"] if c["name"].startswith("The cloud site")][0]["detail"]


def test_a_lost_event_in_the_cloud_fails_the_drill_even_when_everything_else_looks_fine():
    site, plan, result, lines = drill(FakeSite(lose=1), outage=60, verify_timeout=6)
    assert result["passed"] is False
    assert result["report"]["missing_count"] == 1 and result["report"]["complete"] is False


def test_a_producer_that_never_reconnects_is_reported_after_the_drain_timeout():
    site, plan, result, lines = drill(FakeSite(never_reconnect=True), outage=60, drain_timeout=60)
    v = verdicts(result)
    assert result["passed"] is False
    assert v["The tunnel came back and the producer reconnected"] is False and v["The edge disk emptied"] is False
    assert any("did NOT reconnect" in line for line in lines)


def test_a_probe_that_blames_something_else_than_the_tunnel_fails_the_drill():
    site = FakeSite()
    site.probe = lambda: {"verdict": "cloud", "checks": {}, "sentence": "CLOUD SITE: the Kafka door does not answer"}
    site, plan, result, lines = drill(site, outage=60)
    assert verdicts(result)["The probe pointed at the tunnel"] is False and result["passed"] is False


def test_a_probe_that_could_not_run_is_not_asked_and_does_not_fail_the_drill():
    site = FakeSite()
    site.probe = lambda: None
    site, plan, result, lines = drill(site, outage=60)
    assert verdicts(result)["The probe pointed at the tunnel"] is None and result["passed"] is True


def test_the_drill_passes_only_when_the_count_in_the_cloud_was_asked_and_said_yes():
    count = drilllib.COUNT_CHECK
    assert drilllib.passed([("a", True, ""), (count, True, "")]) is True
    assert drilllib.passed([("a", True, ""), ("b", None, ""), (count, True, "")]) is True       # a question that could not be asked does not fail it
    assert drilllib.passed([("a", True, "")]) is False                                         # no count at all
    assert drilllib.passed([("a", True, ""), (count, None, "")]) is False
    assert drilllib.passed([("a", False, ""), (count, True, "")]) is False
    assert drilllib.passed([("a", True, ""), (count, False, "")]) is False


def test_an_alert_that_never_fires_fails_the_drill():
    site, plan, result, lines = drill(FakeSite(alert_answer="never"), outage=60)
    assert verdicts(result)["The alert EdgeSiteUnreachable fired"] is False and result["passed"] is False


def test_when_prometheus_cannot_be_asked_the_alert_check_is_skipped_not_failed():
    site, plan, result, lines = drill(FakeSite(alert_answer="unreachable"), outage=60)
    assert verdicts(result)["The alert EdgeSiteUnreachable fired"] is None
    assert result["passed"] is True
    assert any("not asked" in line for line in lines)


def test_a_cut_that_did_not_cut_is_reported():
    site = FakeSite()
    site.cut = lambda: site.log.append("cut")     # nothing happens: the tunnel stays up
    site.tunnel_up = lambda: True
    site, plan, result, lines = drill(site, outage=60)
    assert verdicts(result)["The tunnel was really cut"] is False and result["passed"] is False


def test_a_producer_that_confirms_events_without_a_tunnel_is_caught():
    site = FakeSite()
    original = site.step

    def leaky_step():
        original()

        if not site.tunnel and site.down_for > 20:
            site.confirmed += 1             # something confirmed an event with no tunnel: the numbers cannot be trusted

    site.step = leaky_step
    site, plan, result, lines = drill(site, outage=60, verify_timeout=6)
    assert verdicts(result)["Kafka confirmed nothing while the tunnel was down"] is False and result["passed"] is False


# ---- problems that stop the drill

def test_a_site_that_is_not_ready_stops_the_drill_before_anything_is_cut():
    site = FakeSite(problems=["kafka-0 is not ready"])

    with pytest.raises(lib.Fail, match="kafka-0 is not ready"):
        drill(site)

    assert site.log == []


def test_a_producer_that_never_gets_an_event_through_stops_the_drill_before_the_cut():
    site = FakeSite(metrics_down=True)

    with pytest.raises(lib.Fail, match="has not got an event through"):
        drill(site)

    assert "cut" not in site.log


def test_an_error_while_the_tunnel_is_down_brings_the_tunnel_back_up():
    site = FakeSite(explode_in_outage=True)

    with pytest.raises(RuntimeError, match="boom"):
        drill(site, outage=60)

    assert site.tunnel is True and site.log[-1] == "restore"


def test_a_tunnel_that_cannot_be_brought_back_is_said_loudly():
    site = FakeSite(explode_in_outage=True)

    def broken_restore():
        raise lib.Fail("wg-quick up wg0 failed")

    site.restore = broken_restore
    plan = drilllib.Plan(run_id="drill-test", outage=60)
    lines = []

    with pytest.raises(RuntimeError):
        drilllib.run_drill(site, plan, lambda text="": lines.append(text), clock=site.clock, sleep=site.sleep)

    assert any("THE TUNNEL IS STILL DOWN" in line and "make tunnel-up" in line for line in lines)


# ---- the plan

def test_an_outage_too_short_for_the_alert_is_refused():
    with pytest.raises(ValueError, match="at least 30"):
        drilllib.Plan(run_id="x", outage=10)


def test_a_run_that_would_fill_the_spool_is_refused():
    with pytest.raises(ValueError, match="fill the spool"):
        drilllib.Plan(run_id="x", rate=500, outage=600)


def test_a_run_longer_than_the_rest_check_accepts_is_refused():
    with pytest.raises(ValueError, match="more than the REST check accepts"):
        drilllib.Plan(run_id="x", rate=200, outage=100, total=2_000_000)


def test_the_limits_of_the_drill_equal_the_limits_of_the_producer_and_the_rest_api():
    assert drilllib.MAX_EVENTS == MAX_EXPECTED
    assert f'"SPOOL_MAX_EVENTS", "{drilllib.SPOOL_LIMIT}"' in (ROOT / "producer" / "producer.py").read_text()


def test_the_alert_the_drill_waits_for_exists_in_the_prometheus_rules():
    assert "alert: " + drilllib.ALERT in (ROOT / "observability" / "prometheus.yaml").read_text()


# ---- what is printed

def test_every_line_of_the_timeline_shows_tunnel_kafka_and_the_disk():
    site, plan, result, lines = drill(outage=60)
    cut_lines = [line for line in lines if line.lstrip().startswith("TUNNEL CUT")]
    assert cut_lines and all("tunnel DOWN" in line and "Kafka connected" in line and "on disk" in line for line in cut_lines)
    assert any("ALERT EdgeSiteUnreachable FIRING" in line for line in cut_lines)


def test_the_result_line_is_the_last_line_and_the_summary_has_the_numbers_for_the_video():
    site, plan, result, lines = drill(outage=60)
    text = "\n".join(lines)
    assert lines[-1].startswith("RESULT: PASS") and "WHAT HAPPENED" in text and "CHECKS" in text
    assert "the cloud site holds" in text and f"{plan.total} of {plan.total}" in text


def meanwhile_line(before_confirmed=430, settled_confirmed=482, with_settled=True):
    """The line 'events made meanwhile' of the summary, for numbers like those of a real drill: 433 events made at the last look, 4138 at the restore,
    3653 still on the disk at the restore."""
    marks = {
        "outage_seconds": 183,
        "before_cut": {"created": 433, "confirmed": before_confirmed, "spool": 3, "oldest": 0},
        "at_restore": {"created": 4138, "confirmed": settled_confirmed, "spool": 3653, "oldest": 183},
        "reconnected": 11, "handshake": 11, "drained": 57, "final": {"created": 5200},
    }

    if with_settled:
        marks["settled"] = {"created": 900, "confirmed": settled_confirmed, "spool": 400, "oldest": 15}

    lines = []
    drilllib.summarise(drilllib.Plan(run_id="x"), marks, {"stored": 5200, "expected": 5200, "missing_count": 0}, 0, [], True, lambda text="": lines.append(text))

    return [line for line in lines if "events made meanwhile" in line][0]


def test_the_summary_says_how_many_events_were_confirmed_just_before_the_cut_took_effect():
    line = meanwhile_line(before_confirmed=430, settled_confirmed=482)
    assert " 3705 " in line
    assert "52 of them were confirmed by Kafka just before the cut took effect" in line
    assert "3653 waited on the edge disk, the oldest for 183 s" in line
    assert "all kept" not in line


def test_the_summary_says_all_kept_only_when_nothing_was_confirmed_after_the_last_look():
    line = meanwhile_line(before_confirmed=430, settled_confirmed=430)
    assert " 3705 " in line and "all kept on the edge disk" in line and "3653 waited there" in line
    assert "confirmed by Kafka just before" not in line


def test_the_summary_still_prints_when_the_look_after_the_cut_is_missing():
    line = meanwhile_line(with_settled=False)
    assert " 3705 " in line and "3653 waited" in line


def test_events_confirmed_between_the_last_look_and_the_cut_show_up_in_a_whole_drill():
    site = FakeSite()
    original_cut = site.cut

    def cut_a_moment_later():
        site.created += 10          # ten more events were made and confirmed in the moments between the last look and the cut
        site.confirmed += 10
        original_cut()

    site.cut = cut_a_moment_later
    site, plan, result, lines = drill(site, outage=60)
    line = [line for line in lines if "events made meanwhile" in line][0]
    assert "10 of them were confirmed by Kafka just before the cut took effect" in line
    assert result["passed"] is True and result["report"]["stored"] == plan.total
    detail = [c["detail"] for c in result["checks"] if c["name"].startswith("Events made during the outage")][0]
    assert "10 of them were confirmed by Kafka just before the cut took effect" in detail and "between the last look before the cut and the restore" in detail


def test_a_slow_cut_does_not_fail_the_check_that_events_were_kept_on_the_disk():
    """Events that Kafka confirmed before the tunnel went down are in the cloud, not lost. A cut that takes 8 seconds (a busy computer) lets 160 events
    through at 20 per second; that is more than the 5 seconds of margin of the check, and the drill must still pass."""
    site = FakeSite()
    original_cut = site.cut

    def a_cut_that_takes_eight_seconds():
        site.created += 160
        site.confirmed += 160
        original_cut()

    site.cut = a_cut_that_takes_eight_seconds
    site, plan, result, lines = drill(site, outage=60)
    assert verdicts(result)["Events made during the outage were kept on the edge disk"] is True
    assert result["passed"] is True and result["report"]["stored"] == plan.total


def test_events_lost_from_the_disk_are_still_caught_when_some_were_confirmed_before_the_cut():
    site = FakeSite()
    original_cut, original_step = site.cut, site.step

    def cut_a_moment_later():
        site.created += 52
        site.confirmed += 52
        original_cut()

    def step_that_loses_events():
        original_step()

        if not site.tunnel and site.down_for == 30:
            site.spool -= 300               # 300 events vanish from the disk (more than the margin of the check)
            site.lose = 300

    site.cut, site.step = cut_a_moment_later, step_that_loses_events
    site, plan, result, lines = drill(site, outage=60, verify_timeout=6)
    assert verdicts(result)["Events made during the outage were kept on the edge disk"] is False
    assert result["passed"] is False


# ---- the real site: the glue to Docker, Prometheus and the REST API

def test_cut_and_restore_run_wg_quick_in_the_wireguard_container(monkeypatch):
    calls = []
    monkeypatch.setattr(edge, "exec_in", lambda container, *command, timeout=60: (calls.append((container, command)) or (0, "", "")))
    site = drilllib.RealSite()
    site.cut()
    site.restore()
    assert calls == [(lib.EDGE_WG, ("wg-quick", "down", "wg0")), (lib.EDGE_WG, ("wg-quick", "up", "wg0"))]


def test_a_failing_wg_quick_is_an_error_with_its_message(monkeypatch):
    monkeypatch.setattr(edge, "exec_in", lambda container, *command, timeout=60: (1, "", "RTNETLINK answers: Operation not permitted"))

    with pytest.raises(lib.Fail, match="Operation not permitted"):
        drilllib.RealSite().cut()


def test_the_probe_answer_is_read_from_the_last_line_whatever_the_exit_code(monkeypatch):
    monkeypatch.setattr(edge, "exec_in", lambda container, *command, timeout=60: (1, 'noise\n{"verdict": "tunnel", "checks": {}, "sentence": "TUNNEL: x"}', ""))
    assert drilllib.RealSite().probe()["verdict"] == "tunnel"
    monkeypatch.setattr(edge, "exec_in", lambda container, *command, timeout=60: (1, "Traceback ...", ""))
    assert drilllib.RealSite().probe() is None


def test_the_tunnel_counts_as_up_only_with_a_fresh_handshake(monkeypatch):
    site = drilllib.RealSite()

    for age, expected in ((None, False), (3.0, True), (179.0, True), (500.0, False)):
        monkeypatch.setattr(edge, "handshake_age", lambda age=age: age)
        assert site.tunnel_up() is expected


def test_the_alert_question_asks_prometheus_for_the_firing_alert_and_survives_a_failure(monkeypatch):
    asked = []

    def prom(expression):
        asked.append(expression)
        return answers.pop(0)

    answers = [1.0, None, 0.0]
    monkeypatch.setattr(lib, "prom_number", prom)
    site = drilllib.RealSite()
    assert site.alert_firing("EdgeSiteUnreachable") is True
    assert site.alert_firing("EdgeSiteUnreachable") is False        # no series at all: not firing
    assert site.alert_firing("EdgeSiteUnreachable") is False
    assert 'alertname="EdgeSiteUnreachable"' in asked[0] and 'alertstate="firing"' in asked[0]

    def broken(expression):
        raise lib.Fail("kubectl exec failed")

    monkeypatch.setattr(lib, "prom_number", broken)
    assert site.alert_firing("EdgeSiteUnreachable") is None


def test_the_count_is_asked_through_the_rest_api_with_the_run_and_the_expected_number(monkeypatch):
    asked = []

    def rest(path, **options):
        asked.append(path)
        return answers.pop(0)

    answers = [(200, '{"complete": true, "stored": 5200}'), (None, "no answer"), (200, "not json")]
    monkeypatch.setattr(lib, "rest_get_edge", rest)
    site, plan = drilllib.RealSite(), drilllib.Plan(run_id="drill-1")
    assert site.report(plan) == {"complete": True, "stored": 5200}
    assert site.report(plan) is None and site.report(plan) is None
    assert asked[0] == "/runs/drill-1?expected=5200"


def test_second_copies_are_read_from_the_processor_counter(monkeypatch):
    asked = []
    monkeypatch.setattr(lib, "prom_number", lambda expression: asked.append(expression) or 4.0)
    assert drilllib.RealSite().duplicates() == 4.0 and "processor_duplicates_total" in asked[0]


def test_a_new_run_is_started_with_the_plan_through_the_same_code_as_make_edge_run(monkeypatch):
    seen = {}
    monkeypatch.setattr(edge, "addresses", lambda: ("1.2.3.4", "5.6.7.8"))
    monkeypatch.setattr(edge, "cmd_run", lambda args: seen.update(vars(args)))
    drilllib.RealSite().start_run(drilllib.Plan(run_id="drill-1", rate=25, outage=60))
    assert seen == {"run": "drill-1", "new_run": False, "total": 25 * (20 + 60 + 60), "rate": 25}


def test_the_preflight_names_every_reason_why_the_drill_cannot_start(monkeypatch):
    site = drilllib.RealSite()
    monkeypatch.setattr(lib, "edge_running", lambda: False)
    assert "make edge-up" in site.preflight()[0]

    monkeypatch.setattr(lib, "edge_running", lambda: True)
    monkeypatch.setattr(lib, "stack_problems", lambda: ["kafka-0 is not ready"])
    monkeypatch.setattr(edge, "handshake_age", lambda: 5.0)
    monkeypatch.setattr(site, "probe", lambda: {"verdict": "cloud", "sentence": "CLOUD SITE: the Kafka door does not answer"})
    assert site.preflight() == ["kafka-0 is not ready", "CLOUD SITE: the Kafka door does not answer"]

    monkeypatch.setattr(lib, "stack_problems", lambda: [])
    monkeypatch.setattr(site, "probe", lambda: {"verdict": "ok", "sentence": "OK"})
    assert site.preflight() == []

    monkeypatch.setattr(edge, "handshake_age", lambda: None)
    assert "make tunnel-status" in site.preflight()[0]


# ---- the command

def test_the_command_explains_itself():
    done = subprocess.run([sys.executable, str(ROOT / "scripts" / "drill-tunnel.py"), "--help"], capture_output=True, text=True)
    assert done.returncode == 0 and "--outage" in done.stdout and "--rate" in done.stdout


def test_the_command_refuses_an_outage_that_is_too_short_without_touching_anything():
    done = subprocess.run([sys.executable, str(ROOT / "scripts" / "drill-tunnel.py"), "--outage", "5"], capture_output=True, text=True)
    assert done.returncode == 2 and "at least 30" in done.stdout


def test_the_makefile_target_runs_this_command_and_passes_the_options():
    makefile = (ROOT / "Makefile").read_text()
    assert "$(PYTHON) scripts/drill-tunnel.py $(DRILL_ARGS)" in makefile and (ROOT / "scripts" / "drill-tunnel.py").exists()
