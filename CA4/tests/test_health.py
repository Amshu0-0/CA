# make health: the verdict (OPERATING, DEGRADED, STOPPED) from several signals, and the egress numbers. No Docker, no Kubernetes: made-up signals.
import json

import edge
import healthlib
from healthlib import DEGRADED, OPERATING, STOPPED, classify


def good(**changes):
    """The signals of a healthy site with a run in progress; a test changes what it needs."""
    sig = {
        "edge_running": True,
        "handshake_age": 12.0,
        "probe": "ok",
        "producer": {"producer_kafka_connected": 1, "producer_spool_events": 0, "producer_spool_oldest_seconds": 0, "producer_sending": 1, "producer_breaker_open": 0},
        "spool_limit": 200000,
        "rest_health": 200,
        "rest_ready": 200,
        "expect_growth": True,
        "stored_samples": [100, 200],
        "pods": {"kafka": (1, 1), "mongo": (1, 1), "processor": (1, 1), "restapi": (1, 1), "prometheus": (1, 1), "grafana": (1, 1), "loki": (1, 1),
                 "alloy": (3, 3), "kafka-exporter": (1, 1), "mongodb-exporter": (1, 1)},
    }
    sig.update(changes)
    return sig


def texts(findings):
    return " | ".join(text for _, text in findings)


# ---------------------------------------------------------------- the verdicts

def test_everything_fine_is_operating_with_nothing_to_report():
    assert classify(good()) == (OPERATING, [])


def test_a_cut_tunnel_is_degraded_and_says_how_many_events_wait_and_that_none_is_lost():
    sig = good(probe="tunnel", rest_health=None, rest_ready=None, stored_samples=None, expect_growth=False,
               producer={"producer_kafka_connected": 0, "producer_spool_events": 3600, "producer_spool_oldest_seconds": 180, "producer_sending": 1})
    verdict, findings = classify(sig)
    assert verdict == DEGRADED
    assert "3600 events wait on the edge disk" in texts(findings) and "180 s" in texts(findings) and "none is lost" in texts(findings)
    assert "make tunnel-up" in texts(findings)


def test_kafka_down_is_degraded_from_two_signals_the_probe_and_the_pod():
    pods = good()["pods"]
    pods["kafka"] = (0, 0)
    verdict, findings = classify(good(probe="cloud", pods=pods, rest_health=None, rest_ready=None, stored_samples=None))
    assert verdict == DEGRADED
    assert "Kafka door" in texts(findings) and "Kafka is not ready" in texts(findings)


def test_mongodb_down_is_degraded_and_the_rest_api_says_so():
    pods = good()["pods"]
    pods["mongo"] = (0, 0)
    verdict, findings = classify(good(rest_ready=503, pods=pods, stored_samples=[5, 5]))
    assert verdict == DEGRADED
    assert "MongoDB" in texts(findings) and "Kafka until MongoDB is back" in texts(findings)


def test_mongodb_down_for_a_while_takes_the_rest_pods_out_of_service_and_the_text_does_not_say_that_storing_is_unaffected():
    """What the hand test showed: after about 30 seconds Kubernetes stops sending traffic to the two REST pods (they are not ready without MongoDB), so the REST API
    does not answer at all. The findings must say that MongoDB is the cause, and must not claim that storing is unaffected."""
    pods = good()["pods"]
    pods.update({"mongo": (0, 0), "processor": (0, 1), "restapi": (0, 2)})
    verdict, findings = classify(good(rest_health=None, rest_ready=None, stored_samples=[None, None], pods=pods))
    text = texts(findings)

    assert verdict == DEGRADED
    assert "out of service while MongoDB is down" in text and "MongoDB is not ready" in text and "no processor pod is ready" in text
    assert "not affected" not in text, "with MongoDB down, storing IS affected"
    assert "no REST API pod is ready" not in text, "the REST pods are explained by the MongoDB line"
    assert len(findings) == 3


def test_rest_pods_down_while_mongodb_is_up_still_says_that_storing_is_not_affected():
    pods = good()["pods"]
    pods["restapi"] = (0, 2)
    verdict, findings = classify(good(rest_health=None, rest_ready=None, stored_samples=[None, None], pods=pods))

    assert verdict == DEGRADED
    assert "storing events is not affected" in texts(findings) and "no REST API pod is ready" in texts(findings)


def test_monitoring_down_is_degraded_and_the_text_says_the_events_still_flow():
    pods = good()["pods"]

    for name in ("prometheus", "grafana", "loki"):
        pods[name] = (0, 0)

    verdict, findings = classify(good(pods=pods))
    assert verdict == DEGRADED
    assert len(findings) == 1
    assert "prometheus 0/0, grafana 0/0, loki 0/0" in texts(findings)
    assert "events still flow" in texts(findings) and "make monitoring-up" in texts(findings)


def test_one_alloy_pod_missing_is_reported_as_incomplete_monitoring():
    pods = good()["pods"]
    pods["alloy"] = (2, 3)
    verdict, findings = classify(good(pods=pods))
    assert verdict == DEGRADED and "alloy 2/3" in texts(findings)


def test_edge_containers_not_running_is_stopped():
    verdict, findings = classify(good(edge_running=False, probe=None, producer=None, rest_health=None, rest_ready=None, stored_samples=None))
    assert verdict == STOPPED
    assert "make edge-up" in texts(findings)


def test_a_full_spool_is_stopped_gracefully_and_says_nothing_is_dropped():
    sig = good(probe="tunnel", rest_health=None, rest_ready=None, stored_samples=None,
               producer={"producer_kafka_connected": 0, "producer_spool_events": 199000, "producer_spool_oldest_seconds": 9000, "producer_sending": 1})
    verdict, findings = classify(sig)
    assert verdict == STOPPED
    assert "nothing is dropped" in texts(findings)


def test_a_producer_that_does_not_answer_is_degraded_not_stopped():
    verdict, findings = classify(good(producer=None, stored_samples=None, expect_growth=False))
    assert verdict == DEGRADED and "make edge-logs" in texts(findings)


def test_an_open_circuit_breaker_is_degraded():
    sig = good(probe="cloud", producer={"producer_kafka_connected": 0, "producer_spool_events": 50, "producer_spool_oldest_seconds": 3, "producer_sending": 1, "producer_breaker_open": 1})
    verdict, findings = classify(sig)
    assert verdict == DEGRADED and "circuit breaker" in texts(findings)


def test_a_rest_api_that_does_not_answer_while_the_way_is_open_is_degraded():
    verdict, findings = classify(good(rest_health=None, rest_ready=None, stored_samples=None))
    assert verdict == DEGRADED and "REST API does not answer" in texts(findings)


def test_the_stored_number_that_does_not_grow_while_events_flow_is_degraded():
    verdict, findings = classify(good(stored_samples=[500, 500]))
    assert verdict == DEGRADED and "did not grow" in texts(findings)


def test_the_stored_number_that_does_not_grow_is_fine_when_no_growth_is_expected():
    assert classify(good(stored_samples=[500, 500], expect_growth=False)) == (OPERATING, [])


def test_when_kubernetes_cannot_be_asked_the_verdict_comes_from_the_other_signals_and_says_so():
    verdict, findings = classify(good(pods=None))
    assert verdict == OPERATING
    assert [level for level, _ in findings] == ["unknown"] and "make admin-up" in texts(findings)


def test_the_worst_signal_wins():
    pods = good()["pods"]
    pods["grafana"] = (0, 0)
    verdict, _ = classify(good(pods=pods, edge_running=False, probe=None, producer=None))
    assert verdict == STOPPED


def test_every_degraded_text_tells_what_to_do_or_what_it_means():
    # No finding may be a bare "something is wrong": each names a command, or says what keeps working.
    pods = good()["pods"]
    pods.update(kafka=(0, 0), mongo=(0, 0), processor=(0, 0), restapi=(0, 0), prometheus=(0, 0))
    _, findings = classify(good(pods=pods, probe="outside", rest_health=None, rest_ready=None, stored_samples=None))

    for _, text in findings:
        assert "make " in text or "none is lost" in text or "not affected" in text or "kept" in text or "keeps" in text, text


# ---------------------------------------------------------------- asking the routes

class Reader:
    def __init__(self, **answers):
        self.answers = {"edge_running": True, "spool_limit": 200000, "handshake_age": 5.0, "probe": "ok", "producer_numbers": good()["producer"],
                        "rest_health": 200, "rest_ready": 200, "stored": 100, "pods": good()["pods"], **answers}
        self.asked = []

    def __getattr__(self, name):
        def ask():
            self.asked.append(name)
            answer = self.answers[name]

            if isinstance(answer, Exception):
                raise answer

            return answer.pop(0) if isinstance(answer, list) else answer

        return ask


def test_collect_reads_the_stored_number_twice_with_a_pause_between_when_events_flow():
    reader, pauses = Reader(stored=[100, 190]), []
    sig = healthlib.collect(reader, sleep=pauses.append)
    assert sig["stored_samples"] == [100, 190] and sig["expect_growth"] is True
    assert pauses == [healthlib.STALL_SECONDS]
    assert classify(sig)[0] == OPERATING


def test_collect_does_not_ask_the_rest_api_or_wait_when_the_way_to_the_cloud_is_closed():
    reader, pauses = Reader(probe="tunnel"), []
    sig = healthlib.collect(reader, sleep=pauses.append)
    assert "rest_health" not in reader.asked and "stored" not in reader.asked and pauses == []
    assert sig["rest_health"] is None and sig["stored_samples"] is None


def test_collect_does_not_wait_when_the_backlog_is_big_or_the_run_is_over():
    big = dict(good()["producer"], producer_spool_events=900)
    done = dict(good()["producer"], producer_sending=0)

    for numbers in (big, done):
        pauses = []
        sig = healthlib.collect(Reader(producer_numbers=numbers), sleep=pauses.append)
        assert pauses == [] and sig["expect_growth"] is False


def test_a_route_that_fails_is_reported_as_not_asked_and_never_stops_the_check():
    reader = Reader(probe=RuntimeError("boom"), pods=RuntimeError("no kubectl"), producer_numbers=RuntimeError("no page"))
    sig = healthlib.collect(reader, sleep=lambda seconds: None)
    verdict, findings = classify(sig)
    assert sig["probe"] is None and sig["pods"] is None and sig["producer"] is None
    assert verdict == DEGRADED
    assert "probe could not run" in texts(findings)


def test_with_the_edge_down_only_kubernetes_is_asked():
    reader = Reader(edge_running=False)
    sig = healthlib.collect(reader, sleep=lambda seconds: None)
    assert "probe" not in reader.asked and "pods" in reader.asked
    assert classify(sig)[0] == STOPPED


# ---------------------------------------------------------------- reading kubectl's answer

def pod(name, ready=True, phase="Running", deleting=False):
    metadata = {"labels": {"app.kubernetes.io/name": name}}

    if deleting:
        metadata["deletionTimestamp"] = "2026-12-04T00:00:00Z"

    return {"metadata": metadata, "status": {"phase": phase, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}


def test_pod_summary_counts_ready_and_all_pods_per_component_and_skips_finished_and_deleted_pods():
    answer = {"items": [pod("kafka"), pod("alloy"), pod("alloy"), pod("alloy", ready=False), pod("producer", phase="Succeeded"),
                        pod("grafana", deleting=True), {"metadata": {"labels": {}}, "status": {}}]}
    assert healthlib.pod_summary(answer) == {"kafka": (1, 1), "alloy": (2, 3)}


# ---------------------------------------------------------------- the printed report

def test_the_report_has_the_table_the_verdict_and_one_line_per_finding():
    pods = good()["pods"]
    pods["prometheus"] = (0, 0)
    sig = good(pods=pods)
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "2026-12-04 12:00 CST", egress_line="cloud to laptop 1.0 KiB")
    report = "\n".join(lines)
    assert "VERDICT: DEGRADED" in report
    assert "Monitoring pods (ready/all)" in report and "prometheus 0/0" in report
    assert "Traffic through the tunnel" in report and "none of them needs Prometheus or Grafana" in report
    assert sum(1 for line in lines if line.startswith("  - ")) == 1


def test_the_report_says_so_when_the_stored_number_could_not_be_read_because_mongodb_is_down():
    pods = good()["pods"]
    pods["mongo"] = (0, 0)
    sig = good(pods=pods, rest_ready=503, stored_samples=[None, None])
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
    assert verdict == DEGRADED
    assert "could not be read (the REST API or MongoDB does not answer)" in "\n".join(lines)
    assert "None" not in "\n".join(lines)


def test_the_report_says_no_answer_and_not_not_asked_when_the_rest_api_was_asked_and_did_not_answer():
    """The hand test with MongoDB stopped: the probe said OK, so the REST API WAS asked, and nobody answered. The first version of the report called that
    "not asked (the way to the cloud is not open)", which contradicted the finding below it."""
    pods = good()["pods"]
    pods.update({"mongo": (0, 0), "processor": (0, 1), "restapi": (0, 2)})
    sig = good(rest_health=None, rest_ready=None, stored_samples=[None, None], pods=pods)
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
    report = "\n".join(lines)
    assert "REST API through the tunnel  /health no answer, /ready no answer" in report
    assert "not asked" not in report
    assert "could not be read (the REST API or MongoDB does not answer)" in report


def test_the_report_says_not_asked_when_the_way_to_the_cloud_is_closed():
    for probe in ("tunnel", "cloud", "outside", None):
        sig = good(probe=probe, rest_health=None, rest_ready=None, stored_samples=None, expect_growth=False)
        verdict, findings = classify(sig)
        lines = []
        healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
        assert "not asked (the way to the cloud is not open)" in "\n".join(lines), probe


def test_a_finished_producer_with_nothing_waiting_is_idle_and_not_reported_as_disconnected():
    idle = {"producer_kafka_connected": 0, "producer_spool_events": 0, "producer_spool_oldest_seconds": 0, "producer_sending": 0, "producer_breaker_open": 0}
    sig = good(producer=idle, expect_growth=False, stored_samples=None)
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
    report = "\n".join(lines)
    assert verdict == OPERATING
    assert "no connection open now (nothing waits to be sent)" in report and "connected to Kafka: NO" not in report


def test_no_connection_while_events_wait_is_still_reported_as_NO():
    waiting = {"producer_kafka_connected": 0, "producer_spool_events": 40, "producer_spool_oldest_seconds": 3, "producer_sending": 1, "producer_breaker_open": 0}
    sig = good(producer=waiting, expect_growth=False, stored_samples=None)
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
    assert "connected to Kafka: NO, 40 events waiting" in "\n".join(lines)


def test_an_operating_report_with_an_unasked_route_says_which_line_to_look_at():
    sig = good(pods=None)
    verdict, findings = classify(sig)
    lines = []
    healthlib.render(sig, verdict, findings, lambda text="": lines.append(text), "now")
    report = "\n".join(lines)
    assert "VERDICT: OPERATING" in report and "  ? " in report and "some signals could not be asked" in report


# ---------------------------------------------------------------- the traffic numbers

def test_parse_transfer_reads_what_wg_show_prints():
    assert healthlib.parse_transfer("PEERKEY=\t21500\t128000\n") == (21500, 128000)
    assert healthlib.parse_transfer("A=\t1\t2\nB=\t10\t20\n") == (11, 22)
    assert healthlib.parse_transfer("") is None and healthlib.parse_transfer("garbage") is None


def test_human_bytes():
    assert healthlib.human_bytes(512) == "512 bytes"
    assert healthlib.human_bytes(21500) == "21.0 KiB"
    assert healthlib.human_bytes(5 * 1024 * 1024) == "5.0 MiB"


def test_the_egress_sentence_names_the_billed_direction_and_a_cost():
    sentence = healthlib.egress_sentence(21500, 128000)
    assert "billed" in sentence and "free" in sentence and "14 percent" in sentence
    assert "$0.000002" in sentence                      # 21,500 bytes at $0.09 per GB


# ---------------------------------------------------------------- the Makefile

def dry_run(*arguments):
    """What 'make -n' would run, as lines. The test itself may be running inside 'make test': then make has set MAKEFLAGS and MAKELEVEL, and a second make
    would print 'Entering directory' lines around the commands. So those two are removed from its environment and the directory lines are switched off."""
    import os
    import subprocess
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    clean = {name: value for name, value in os.environ.items() if name not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL")}
    done = subprocess.run(["make", "-n", "--no-print-directory", *arguments], cwd=root, capture_output=True, text=True, env=clean)
    return [line.strip() for line in done.stdout.splitlines() if line.strip()]


def test_the_two_targets_call_the_edge_script_with_the_python_that_is_given_and_health_does_not_need_the_forward_to_open():
    import shutil

    if shutil.which("make") is None:
        import pytest
        pytest.skip("needs make")

    health = dry_run("health", "PYTHON=/venv/python", "HEALTH_ARGS=--strict")
    egress = dry_run("egress", "PYTHON=/venv/python")
    assert any("/venv/python scripts/edge.py health --strict" in line for line in health)
    assert any("admin-tunnel.sh start > /dev/null 2>&1 || true" in line for line in health)          # a closed forward must not stop the other routes
    assert egress == ["/venv/python scripts/edge.py egress"]


# ---------------------------------------------------------------- edge.py: the real glue, with docker and kubectl replaced

def fake_world(monkeypatch, tmp_path, probe_verdict="ok", pods_json=None, transfer="KEY=\t21500\t128000\n"):
    def docker(*args, **kwargs):
        if args[:2] == ("exec", edge.lib.EDGE_WG) and args[-1] == "transfer":
            return 0, transfer, ""

        if args[:2] == ("exec", edge.lib.EDGE_PRODUCER) and args[-1] == "probe.py":
            return (0 if probe_verdict == "ok" else 1), json.dumps({"verdict": probe_verdict, "checks": {}, "sentence": "x"}) + "\n", ""

        raise AssertionError("unexpected docker call " + repr(args))

    monkeypatch.setattr(edge.lib, "edge_running", lambda: True)
    monkeypatch.setattr(edge.lib, "docker", docker)
    monkeypatch.setattr(edge, "handshake_age", lambda: 7.0)
    monkeypatch.setattr(edge, "producer_numbers", lambda: good()["producer"])
    monkeypatch.setattr(edge, "SECRETS", tmp_path)
    monkeypatch.setattr(healthlib, "STALL_SECONDS", 0)

    counts = iter([100, 150])
    monkeypatch.setattr(edge.lib, "rest_get_edge", lambda path, login=True, **kw: (200, json.dumps({"documents": next(counts)})) if path == "/stats" else (200, "{}"))
    monkeypatch.setattr(edge.lib, "kube_json", lambda *a, **k: pods_json if pods_json is not None else {"items": [pod(n) for n in healthlib.PIPELINE + healthlib.MONITORING]})
    edge.TRANSCRIPT.clear()


def run_health(monkeypatch, argv):
    monkeypatch.setattr("sys.argv", ["edge.py"] + argv)
    edge.main()


def test_make_health_on_a_healthy_site_prints_operating(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path)
    run_health(monkeypatch, ["health"])
    out = capsys.readouterr().out
    assert "VERDICT: OPERATING" in out and "growing" in out and "Traffic through the tunnel" in out


def test_make_health_with_the_monitoring_scaled_to_zero_prints_degraded_and_exits_cleanly(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path, pods_json={"items": [pod(n) for n in healthlib.PIPELINE + ("alloy", "kafka-exporter", "mongodb-exporter")]})
    run_health(monkeypatch, ["health"])
    out = capsys.readouterr().out
    assert "VERDICT: DEGRADED" in out and "prometheus 0/0" in out


def test_make_health_strict_exits_with_an_error_unless_operating(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path, probe_verdict="tunnel")

    try:
        run_health(monkeypatch, ["health", "--strict"])
        raise AssertionError("should have exited")
    except SystemExit as stop:
        assert stop.code == 1

    assert "VERDICT: DEGRADED" in capsys.readouterr().out


def test_make_health_saves_its_text_when_asked(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path)
    monkeypatch.setattr(edge, "ROOT", tmp_path)
    run_health(monkeypatch, ["health", "--save", "evidence/health.txt"])
    assert "VERDICT: OPERATING" in (tmp_path / "evidence" / "health.txt").read_text()


def test_make_egress_prints_both_directions(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path)
    run_health(monkeypatch, ["egress"])
    out = capsys.readouterr().out
    assert "cloud site -> laptop" in out and "21.0 KiB" in out and "laptop -> cloud site" in out and "125.0 KiB" in out


def test_make_egress_prints_each_number_once_and_the_share_as_a_sentence(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path)
    run_health(monkeypatch, ["egress"])
    out = capsys.readouterr().out
    assert out.count("21.0 KiB") == 1 and out.count("125.0 KiB") == 1
    assert "The billed direction is 14 percent of the traffic, about $0.000002 at $0.09 per GB" in out


def test_make_health_prints_the_traffic_as_a_short_row(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path)
    run_health(monkeypatch, ["health"])
    out = capsys.readouterr().out
    row = [line for line in out.splitlines() if "Traffic through the tunnel" in line][0]
    assert "21.0 KiB" in row and "125.0 KiB" in row and "percent" not in row


def test_make_egress_says_what_to_do_when_the_tunnel_has_no_counters(monkeypatch, tmp_path, capsys):
    fake_world(monkeypatch, tmp_path, transfer="")

    try:
        run_health(monkeypatch, ["egress"])
        raise AssertionError("should have exited")
    except SystemExit as stop:
        assert stop.code == 1

    assert "make tunnel-up" in capsys.readouterr().out
