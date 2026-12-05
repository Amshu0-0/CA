"""scripts/check-no-client-cert.py: the check that the Kafka door refuses a client without a certificate.

The script is run as it runs in the producer container (a separate Python process that reads its settings from the environment) against a
made-up door on the loopback address: a TLS server that either demands a client certificate (as Kafka does, KAFKA_SSL_CLIENT_AUTH=required)
or does not ask for one. The certificates are made here with the code of the stack (processor/bootstrap.py), in a temporary folder.
"""
import ast
import os
import socket
import ssl
import subprocess
import sys
import threading
from pathlib import Path

import pytest

import bootstrap

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check-no-client-cert.py"


def make_files(folder):
    """A CA, a server certificate for 127.0.0.1 and a client certificate, all of that CA, written as files."""
    ca_key, ca_cert = bootstrap.make_ca()
    server_key, server_cert = bootstrap.make_leaf(ca_key, ca_cert, "test-door", "server", ip_addresses=["127.0.0.1"])
    client_key, client_cert = bootstrap.make_leaf(ca_key, ca_cert, "test-client", "client")
    files = {"ca": bootstrap.cert_pem(ca_cert), "server-cert": bootstrap.cert_pem(server_cert), "server-key": bootstrap.key_pem(server_key),
             "client-cert": bootstrap.cert_pem(client_cert), "client-key": bootstrap.key_pem(client_key)}

    for name, content in files.items():
        (folder / (name + ".pem")).write_bytes(content)

    return {name: str(folder / (name + ".pem")) for name in files}


def start_door(files, demand_certificate):
    """A TLS server that accepts connections, holds each one open and reads from it. Returns (its port, a function that stops it)."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(files["server-cert"], files["server-key"])

    if demand_certificate:
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(files["ca"])

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(5)
    listener.settimeout(0.2)
    stop = threading.Event()

    def serve(connection):
        try:
            with context.wrap_socket(connection, server_side=True) as tls:
                tls.settimeout(2)
                tls.recv(1)
        except (OSError, ssl.SSLError):
            pass

    def run():
        while not stop.is_set():
            try:
                connection, _ = listener.accept()
            except OSError:
                continue

            threading.Thread(target=serve, args=(connection,), daemon=True).start()

        listener.close()

    threading.Thread(target=run, daemon=True).start()
    return listener.getsockname()[1], stop.set


def run_script(files, port):
    env = dict(os.environ, PROBE_KAFKA="127.0.0.1:" + str(port), KAFKA_SSL_CA_FILE=files["ca"], KAFKA_SSL_CERT_FILE=files["client-cert"],
               KAFKA_SSL_KEY_FILE=files["client-key"], CHECK_WAIT_SECONDS="0.5")
    # the script is fed through the standard input, as in "docker exec -i ca4-edge-producer python - < scripts/check-no-client-cert.py"
    done = subprocess.run([sys.executable, "-"], input=SCRIPT.read_bytes(), env=env, capture_output=True, timeout=60)
    return done.returncode, done.stdout.decode()


def test_the_script_runs_on_the_oldest_python_that_the_images_use():
    ast.parse(SCRIPT.read_text(), feature_version=(3, 8))


def test_a_door_that_demands_a_certificate_passes(tmp_path):
    files = make_files(tmp_path)
    port, stop = start_door(files, demand_certificate=True)
    code, out = run_script(files, port)
    stop()
    assert code == 0, out
    assert "with the laptop's client certificate: the TLS handshake finished" in out
    assert "-> ACCEPTED" in out
    assert "-> REFUSED" in out
    assert "RESULT: PASS" in out


def test_a_door_that_does_not_ask_for_a_certificate_is_reported_as_not_as_expected(tmp_path):
    files = make_files(tmp_path)
    port, stop = start_door(files, demand_certificate=False)
    code, out = run_script(files, port)
    stop()
    assert code == 1, out
    assert out.count("-> ACCEPTED") == 2
    assert "RESULT: NOT AS EXPECTED" in out
    assert "RESULT: PASS" not in out


def test_a_closed_door_is_no_answer_and_never_a_pass(tmp_path):
    files = make_files(tmp_path)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    listener.close()
    code, out = run_script(files, port)
    assert code == 1, out
    assert out.count("-> NO ANSWER") == 2
    assert "RESULT: PASS" not in out


def test_a_broker_that_does_not_trust_the_stack_ca_is_not_a_pass(tmp_path):
    """The check has two halves: the broker's certificate must be one of the stack's CA, or nothing it says counts."""
    files = make_files(tmp_path)
    other_folder = tmp_path / "other"          # a second stack, with its own CA: the door below is not the stack's door
    other_folder.mkdir()
    other = make_files(other_folder)
    port, stop = start_door(other, demand_certificate=True)
    code, out = run_script(files, port)
    stop()
    assert code == 1, out
    assert "RESULT: PASS" not in out


@pytest.mark.parametrize("text", ["BEGIN PRIVATE", "AKIA"])
def test_the_script_holds_no_secret(text):
    assert text not in SCRIPT.read_text()
