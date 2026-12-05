# "make edge-config" with the cloud site played by fakes: what is written, with which permissions, and when a run is kept or replaced.
import os
import stat
from types import SimpleNamespace

import ca4lib
import edge
import wgkeys


def arguments(**more):
    values = dict(run=None, new_run=False, total=None, rate=None, wipe=False, save=None)
    values.update(more)
    return SimpleNamespace(**values)


def setup(monkeypatch, tmp_path):
    monkeypatch.setattr(edge, "SECRETS", tmp_path / "edge")
    monkeypatch.setattr(edge, "terraform_output", lambda name: {"gateway_public_ip": "203.0.113.7", "server_public_ip": "203.0.113.8"}[name])
    monkeypatch.setattr(ca4lib, "config_value", lambda configmap, key: "network-flows")
    monkeypatch.setattr(ca4lib, "secret_value", lambda secret, key: ("content of " + secret + "/" + key).encode())
    edge.MASKS.clear()
    edge.cmd_keys(arguments())
    (tmp_path / "edge" / "gateway.pub").write_text("GATEWAYPUBLICKEY=\n")


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def test_keys_are_made_once_and_the_private_key_is_for_this_user_only(monkeypatch, tmp_path, capsys):
    setup(monkeypatch, tmp_path)
    folder = tmp_path / "edge"
    first = (folder / "wg-edge.key").read_text()
    assert mode(folder / "wg-edge.key") == 0o600 and mode(folder) == 0o700
    assert (folder / "wg-edge.pub").read_text().strip() == wgkeys.public_from_private(first.strip())
    edge.cmd_keys(arguments())
    assert (folder / "wg-edge.key").read_text() == first          # not replaced
    assert first.strip() not in capsys.readouterr().out            # and never printed


def test_config_writes_the_tunnel_the_settings_and_the_certificate_files(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments())
    folder = tmp_path / "edge"
    conf = (folder / "wg0.conf").read_text()
    assert "Endpoint = 203.0.113.7:51820" in conf and "PublicKey = GATEWAYPUBLICKEY=" in conf and "AllowedIPs = 10.99.1.1/32, 10.20.1.0/24" in conf
    assert mode(folder / "wg0.conf") == 0o600
    env = edge.read_env(folder / "producer.env")
    assert env["KAFKA_BROKER"] == "kafka.ca4.internal:30092" and env["KAFKA_TOPIC"] == "network-flows" and env["EDGE_EVENT_TOTAL"] == "200"
    assert env["PROBE_GATEWAY_PUBLIC"] == "203.0.113.7:22" and env["REST_ADDRESS"] == "api.ca4.internal:30080"
    assert env["PROBE_KAFKA"] == "kafka.ca4.internal:30092"
    assert (folder / "pki" / "tls.key").read_text() == "content of kafka-client-producer/tls.key"
    assert mode(folder / "pki") == 0o755 and mode(folder / "pki" / "tls.key") == 0o644      # readable by the user inside the container


def test_the_public_addresses_never_appear_in_printed_text(monkeypatch, tmp_path, capsys):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments())
    out = capsys.readouterr().out
    assert "203.0.113.7" not in out and "<gateway-public-ip>" in out


def test_a_second_config_keeps_the_run_so_a_restart_carries_on(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments(run="run-keep", total=500, rate=5.0))
    edge.cmd_config(arguments())
    env = edge.read_env(tmp_path / "edge" / "producer.env")
    assert env["EDGE_RUN_ID"] == "run-keep" and env["EDGE_EVENT_TOTAL"] == "500" and env["EDGE_RATE"] == "5.0"


def test_a_new_run_gets_a_new_name_and_the_default_size(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments(run="run-old", total=500))
    edge.cmd_config(arguments(new_run=True))
    env = edge.read_env(tmp_path / "edge" / "producer.env")
    assert env["EDGE_RUN_ID"] != "run-old" and env["EDGE_RUN_ID"].startswith("run-") and env["EDGE_EVENT_TOTAL"] == "200"


def test_asking_for_a_named_run_sets_it(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments())
    edge.cmd_config(arguments(run="drill-1", total=6000, rate=20.0))
    env = edge.read_env(tmp_path / "edge" / "producer.env")
    assert (env["EDGE_RUN_ID"], env["EDGE_EVENT_TOTAL"], env["EDGE_RATE"]) == ("drill-1", "6000", "20.0")


def test_config_refuses_politely_when_the_cloud_gateway_key_is_missing(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    (tmp_path / "edge" / "gateway.pub").unlink()

    try:
        edge.cmd_config(arguments())
        raise AssertionError("should have failed")
    except ca4lib.Fail as problem:
        assert "make cluster-up" in str(problem)


def test_the_config_file_reader_reads_values_comments_and_quotes():
    assert ca4lib.config_file("tunnel_cidr") == "10.99.1.0/30"
    assert ca4lib.config_file("admin_cidr") == "auto"
    assert ca4lib.config_file("nothing_like_this", "fallback") == "fallback"
    assert ca4lib.server_private_ip() == "10.20.1.10"


def test_the_producer_settings_hold_names_and_no_address_of_the_cloud_site(monkeypatch, tmp_path):
    setup(monkeypatch, tmp_path)
    edge.cmd_config(arguments())
    written = (tmp_path / "edge" / "producer.env").read_text()
    assert "10.20.1." not in written          # the names are turned into an address by the tunnel container's hosts file, not here


def test_the_two_names_come_from_the_configuration_file():
    assert ca4lib.config_file("kafka_name") == "kafka.ca4.internal" and ca4lib.config_file("api_name") == "api.ca4.internal"


def test_docker_compose_gets_the_names_and_the_one_address_from_the_configuration(monkeypatch):
    seen = {}

    def fake_run(command, env=None, timeout=None):
        seen["env"] = env
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(edge.subprocess, "run", fake_run)
    assert edge.compose("config", "--quiet") == 0
    assert (seen["env"]["KAFKA_NAME"], seen["env"]["API_NAME"], seen["env"]["CLOUD_SERVER_IP"]) == ("kafka.ca4.internal", "api.ca4.internal", "10.20.1.10")


def fake_exec(outputs):
    """exec_in with prepared answers (code, out, err), one per call; the last one repeats."""
    calls = []

    def run(container, *command, timeout=60):
        calls.append((container, command))
        return outputs[min(len(calls) - 1, len(outputs) - 1)]

    run.calls = calls
    return run


def test_the_names_check_passes_when_both_names_lead_to_the_server(monkeypatch):
    answer = (0, "kafka.ca4.internal -> 10.20.1.10\napi.ca4.internal -> 10.20.1.10\n", "")
    monkeypatch.setattr(edge, "exec_in", fake_exec([answer]))
    ok, lines = edge.names_lead_to_server(tries=1)
    assert ok and lines == ["kafka.ca4.internal -> 10.20.1.10", "api.ca4.internal -> 10.20.1.10"]


def test_the_names_check_fails_when_a_name_is_unknown_or_leads_elsewhere(monkeypatch):
    unknown = (1, "kafka.ca4.internal -> NOT FOUND ([Errno -2] Name or service not known)\napi.ca4.internal -> 10.20.1.10\n", "")
    monkeypatch.setattr(edge, "exec_in", fake_exec([unknown]))
    ok, lines = edge.names_lead_to_server(tries=1)
    assert not ok and "NOT FOUND" in lines[0]
    elsewhere = (0, "kafka.ca4.internal -> 192.0.2.9\napi.ca4.internal -> 10.20.1.10\n", "")
    monkeypatch.setattr(edge, "exec_in", fake_exec([elsewhere]))
    assert not edge.names_lead_to_server(tries=1)[0]


def test_the_names_check_waits_for_a_producer_that_is_still_starting(monkeypatch):
    starting = (1, "", "Error response from daemon: container is restarting")
    ready = (0, "kafka.ca4.internal -> 10.20.1.10\napi.ca4.internal -> 10.20.1.10\n", "")
    run = fake_exec([starting, starting, ready])
    monkeypatch.setattr(edge, "exec_in", run)
    monkeypatch.setattr(edge.time, "sleep", lambda seconds: None)
    assert edge.names_lead_to_server(tries=5)[0] and len(run.calls) == 3


def test_the_names_check_gives_up_with_a_sentence_when_nothing_answers(monkeypatch):
    monkeypatch.setattr(edge, "exec_in", fake_exec([(1, "", "")]))
    monkeypatch.setattr(edge.time, "sleep", lambda seconds: None)
    ok, lines = edge.names_lead_to_server(tries=2)
    assert not ok and lines == ["(the producer container did not answer)"]


def test_the_smoke_test_counts_pods_in_the_plural_unless_there_is_one():
    assert ca4lib.plural(1, "processor pod") == "1 processor pod"
    assert ca4lib.plural(2, "processor pod") == "2 processor pods"
    assert ca4lib.plural(0, "REST API pod") == "0 REST API pods"
