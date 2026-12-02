import base64
import shutil
import subprocess
import sys
from pathlib import Path

import edge
import probe
import wgkeys
from producer import Settings

ROOT = Path(__file__).resolve().parent.parent


# ---- the probe: where does the connection break?

def test_everything_fine():
    assert probe.diagnose(True, True, True)[0] == "ok"


def test_the_tunnel_works_but_the_kafka_door_does_not_answer_is_a_cloud_problem():
    code, sentence = probe.diagnose(True, False, True)
    assert code == "cloud" and "Kafka door" in sentence


def test_the_gateway_answers_outside_but_not_through_the_tunnel_is_a_tunnel_problem():
    code, sentence = probe.diagnose(False, False, True)
    assert code == "tunnel" and "make tunnel-up" in sentence


def test_nothing_answers_anywhere_is_the_internet_or_the_gateway():
    assert probe.diagnose(False, False, False)[0] == "outside"


def test_without_the_public_address_the_probe_says_it_could_not_tell_the_two_apart():
    code, sentence = probe.diagnose(False, False, None)
    assert code == "tunnel" and "skipped" in sentence


def test_split_reads_host_and_port():
    assert probe.split("kafka.ca4.internal:30092") == ("kafka.ca4.internal", 30092)
    assert probe.split("10.99.1.1:22") == ("10.99.1.1", 22)


def test_the_probe_has_no_address_of_its_own_and_says_which_setting_is_missing(monkeypatch):
    for name in ("PROBE_GATEWAY_TUNNEL", "PROBE_KAFKA", "PROBE_GATEWAY_PUBLIC"):
        monkeypatch.delenv(name, raising=False)

    try:
        probe.main()
        raise AssertionError("should have stopped")
    except SystemExit as stop:
        assert "PROBE_GATEWAY_TUNNEL" in str(stop.code) and "PROBE_KAFKA" in str(stop.code)


def test_the_rest_call_has_no_address_of_its_own_either(monkeypatch):
    import restcall

    monkeypatch.delenv("REST_ADDRESS", raising=False)
    monkeypatch.setattr(sys, "argv", ["restcall.py", "/stats"])

    try:
        restcall.main()
        raise AssertionError("should have stopped")
    except SystemExit as stop:
        assert "REST_ADDRESS is not set" in str(stop.code) and "api.ca4.internal" in str(stop.code)


# ---- WireGuard keys: the RFC 7748 test vectors

def test_x25519_matches_the_rfc_7748_vector():
    scalar = bytes.fromhex("a546e36bf0527c9d3b16154b82465edd62144c0ac1fc5a18506a2244ba449ac4")
    u = bytes.fromhex("e6db6867583030db3594c1a424b15f7c726624ec26b3353b10a903a6d0ab1c4c")
    assert wgkeys.x25519(scalar, u).hex() == "c3da55379de9c6908e94ea4df28d084f32eccf03491c71f754b4075577a28552"


def test_the_alice_and_bob_keys_of_the_rfc_agree_on_one_shared_secret():
    alice = bytes.fromhex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a")
    bob = bytes.fromhex("5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb")
    alice_public, bob_public = wgkeys.x25519(alice, wgkeys.BASE_POINT), wgkeys.x25519(bob, wgkeys.BASE_POINT)
    assert alice_public.hex() == "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
    assert wgkeys.x25519(alice, bob_public) == wgkeys.x25519(bob, alice_public)
    assert wgkeys.x25519(alice, bob_public).hex() == "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742"


def test_a_generated_key_is_44_characters_clamped_and_gives_a_stable_public_key():
    private = wgkeys.generate_private()
    raw = base64.b64decode(private)
    assert len(private) == 44 and len(raw) == 32 and raw[0] & 7 == 0 and raw[31] & 128 == 0 and raw[31] & 64 == 64
    assert wgkeys.public_from_private(private) == wgkeys.public_from_private(private) and len(wgkeys.public_from_private(private)) == 44
    assert wgkeys.generate_private() != private


# ---- what edge.py writes

def conf():
    return edge.wg_conf("PRIVATEKEY=", "GATEWAYPUB=", "203.0.113.7:51820", "10.99.1.2", "10.99.1.0/30", "10.99.1.1", "10.20.1.0/24", "1380")


def test_the_tunnel_configuration_sends_only_the_cloud_through_the_tunnel():
    text = conf()
    assert "Address = 10.99.1.2/30" in text and "MTU = 1380" in text and "PersistentKeepalive = 25" in text
    assert "AllowedIPs = 10.99.1.1/32, 10.20.1.0/24" in text
    assert "0.0.0.0/0" not in text                   # the laptop's other traffic does not go through the cloud
    assert "Endpoint = 203.0.113.7:51820" in text


def producer_env_dict():
    env = edge.producer_env("kafka.ca4.internal:30092", "network-flows", "run-1", 200, 20, "203.0.113.7:22", "api.ca4.internal:30080", "10.99.1.1")
    return {line.split("=", 1)[0]: line.split("=", 1)[1] for line in env.splitlines() if "=" in line and not line.startswith("#")}


def test_the_settings_that_edge_py_writes_are_exactly_what_the_producer_reads(monkeypatch):
    values = producer_env_dict()

    for name, value in values.items():
        monkeypatch.setenv(name, value)

    settings = Settings(edge=True)
    assert settings.broker == "kafka.ca4.internal:30092" and settings.run_id == "run-1" and settings.total == 200 and settings.rate == 20.0
    assert settings.ssl_key == "/etc/pki/kafka-client/tls.key" and settings.metrics_port == 8001


def test_the_probe_settings_are_written_for_the_probe():
    values = producer_env_dict()
    assert values["PROBE_KAFKA"] == "kafka.ca4.internal:30092" and values["PROBE_GATEWAY_TUNNEL"] == "10.99.1.1:22" and values["PROBE_GATEWAY_PUBLIC"] == "203.0.113.7:22"


def test_read_env_ignores_comments_and_missing_files(tmp_path):
    path = tmp_path / "e.env"
    path.write_text("# comment\nA=1\nB=two=2\n")
    assert edge.read_env(path) == {"A": "1", "B": "two=2"}
    assert edge.read_env(tmp_path / "missing.env") == {}


def test_public_addresses_are_replaced_in_everything_that_is_printed(capsys):
    edge.MASKS.clear()
    edge.MASKS["203.0.113.7"] = "<gateway-public-ip>"
    edge.say("Endpoint 203.0.113.7:51820")
    assert capsys.readouterr().out.strip() == "Endpoint <gateway-public-ip>:51820"
    edge.MASKS.clear()


def test_run_names_sort_by_time():
    assert edge.new_run_id().startswith("run-20")


# ---- the whole repository agrees with itself

def test_make_verify_passes():
    done = subprocess.run([sys.executable, str(ROOT / "scripts" / "verify_ca4.py")], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-1500:]
    assert "RESULT: PASS" in done.stdout


NAMES_CHECK = "are written only in infra/config.yml and the documents"


def names_check_in_a_copy(tmp_path, extra_files):
    """Runs the verifier on a copy of this folder with extra files added (relative path -> text) and returns the line of the check
    'no address of the cloud machines outside infra/config.yml and the documents'."""
    copy = tmp_path / "CA4"
    shutil.copytree(ROOT, copy, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache", ".ruff_cache", ".secrets", ".terraform"))

    for relative, text in extra_files.items():
        (copy / relative).parent.mkdir(parents=True, exist_ok=True)
        (copy / relative).write_text(text)

    done = subprocess.run([sys.executable, str(copy / "scripts" / "verify_ca4.py")], capture_output=True, text=True)

    return [line for line in done.stdout.splitlines() if NAMES_CHECK in line][0]


def test_the_files_that_terraform_and_ansible_write_do_not_fail_the_check_for_addresses(tmp_path):
    """After make cluster-up and again after make destroy, the state of Terraform (and its backup) and the Ansible inventory name the machines'
    addresses. That is their job, Git ignores them, and the check must not trip over them."""
    written = {"infra/terraform/terraform.tfstate": '{"private_ip": "10.20.1.10"}\n',
               "infra/terraform/terraform.tfstate.backup": '{"private_ip": "10.20.1.5", "other": "10.20.1.11", "agent": "10.20.1.12"}\n',
               "infra/ansible/inventory.ini": "ca4-server ansible_host=203.0.113.7 node_ip=10.20.1.10\n",
               "infra/ansible/known_hosts": "10.20.1.10 ssh-ed25519 AAAA\n"}
    assert names_check_in_a_copy(tmp_path, written).lstrip().startswith("ok")


def test_an_address_in_a_file_of_the_project_still_fails_the_check_for_addresses(tmp_path):
    line = names_check_in_a_copy(tmp_path, {"producer/leak.py": 'KAFKA = "10.20.1.10:30092"\n'})
    assert line.lstrip().startswith("FAIL") and "producer/leak.py:1" in line
