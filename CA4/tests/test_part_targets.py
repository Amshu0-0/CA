"""The six failure-test targets of the Makefile (kafka, mongo, monitoring: down and up) call kubectl as the runbook says they do.

A fake kubectl records what it is asked. The SSH forward (the rule admin-up), which needs the real cluster, is replaced by a rule that does
nothing, in a small makefile that includes the real one (this works the same in GNU Make 3.81, the version on a Mac, and in 4.x).
"""
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

pytestmark = pytest.mark.skipif(shutil.which("make") is None or shutil.which("bash") is None, reason="needs make and bash")

CASES = [
    ("kafka-down", ["-n ca4 scale statefulset/kafka --replicas=0"], "make kafka-up"),
    ("kafka-up", ["-n ca4 scale statefulset/kafka --replicas=1", "-n ca4 rollout status statefulset/kafka"], "make tunnel-status"),
    ("mongo-down", ["-n ca4 scale statefulset/mongo --replicas=0"], "make mongo-up"),
    ("mongo-up", ["-n ca4 scale statefulset/mongo --replicas=1", "-n ca4 rollout status statefulset/mongo"], "make rest-demo"),
    ("monitoring-down", ["-n ca4 scale deployment/prometheus deployment/loki deployment/grafana --replicas=0"], "make monitoring-up"),
    ("monitoring-up", ["-n ca4 scale deployment/prometheus deployment/loki deployment/grafana --replicas=1",
                       "-n ca4 rollout status deployment/prometheus", "-n ca4 rollout status deployment/loki",
                       "-n ca4 rollout status deployment/grafana"], "make alerts"),
]


def make_command(tmp_path, target, fake):
    wrapper = tmp_path / "wrapper.mk"
    wrapper.write_text("include " + str(ROOT / "Makefile") + "\nadmin-up: ; @true\n")
    return ["make", "-f", str(wrapper), target, "KUBECTL=" + str(fake)]


def run_make(tmp_path, target):
    fake = tmp_path / "kubectl"
    log = tmp_path / "calls.log"
    fake.write_text("#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"" + str(log) + "\"\ncase \"$*\" in *\"rollout status\"*) echo fake rolled out;; esac\nexit 0\n")
    fake.chmod(0o755)
    done = subprocess.run(make_command(tmp_path, target, fake), cwd=ROOT, capture_output=True, text=True, timeout=60)
    calls = log.read_text().splitlines() if log.exists() else []
    return done, calls


@pytest.mark.parametrize("target,expected_calls,next_command", CASES)
def test_the_target_asks_kubectl_for_exactly_what_the_runbook_says(tmp_path, target, expected_calls, next_command):
    done, calls = run_make(tmp_path, target)

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(calls) == len(expected_calls), calls

    for call, expected in zip(calls, expected_calls):
        assert call.startswith(expected), (call, expected)

    assert next_command in done.stdout, "the message must tell the person what to look at or run next"


def test_a_down_target_stops_when_kubectl_fails_and_does_not_claim_success(tmp_path):
    fake = tmp_path / "kubectl"
    fake.write_text("#!/bin/bash\necho kubectl failed >&2\nexit 1\n")
    fake.chmod(0o755)
    done = subprocess.run(make_command(tmp_path, "kafka-down", fake), cwd=ROOT, capture_output=True, text=True, timeout=60)

    assert done.returncode != 0
    assert not any(line.startswith("Kafka is DOWN") for line in done.stdout.splitlines()), "make echoes the command, but the message itself must not be printed"


def test_every_command_that_the_six_messages_name_is_a_target():
    text = (ROOT / "Makefile").read_text()
    targets = set(re.findall(r"^([a-z][a-z0-9-]*):", text, flags=re.M))
    block = text[text.index("kafka-down: admin-up"):]
    named = set(re.findall(r"\bmake ([a-z][a-z0-9-]*)", block))

    assert {"kafka-up", "mongo-up", "monitoring-up", "tunnel-status", "alerts", "rest-demo"} <= named
    assert not (named - targets), sorted(named - targets)


def test_the_persistent_volume_claims_are_kept_when_kafka_or_mongo_is_scaled_to_zero():
    """The reason scale-to-zero is safe: the claim stays, so the disk (and what it holds) is back when the pod returns."""
    for manifest in ("kafka/kafka.yaml", "db/mongo.yaml"):
        text = (ROOT / manifest).read_text()

        assert re.search(r"persistentVolumeClaimRetentionPolicy:\s*\n\s*whenDeleted: Delete\s*\n\s*whenScaled: Retain", text), manifest
