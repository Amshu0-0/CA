"""The evidence clean-up: what it replaces, what it leaves alone, what it refuses, and that make verify catches a file that was not cleaned.

Every address below is made up. The home folder name in the tests is "someone", not a real one.
"""
import subprocess
import sys
from pathlib import Path

import scrublib

ROOT = Path(__file__).resolve().parent.parent
DATASET = scrublib.dataset_addresses(ROOT)
PUBLIC = "52.14.9.200"          # an address of the public internet (made up for this test)
TUNNEL_AND_PRIVATE = ["10.99.1.1", "10.99.1.2", "10.20.1.10", "10.30.0.3", "127.0.0.1", "192.168.10.5", "172.20.0.3", "100.64.0.1", "169.254.169.254", "0.0.0.0"]


def clean(text, **kwargs):
    return scrublib.scrub(text, DATASET, **kwargs)


def test_a_public_address_is_replaced_and_the_addresses_of_the_two_sites_are_not():
    text = "gateway " + PUBLIC + " tunnel 10.99.1.1 server 10.20.1.10 edge 10.30.0.3 loopback 127.0.0.1"
    cleaned, counts = clean(text)
    assert cleaned == "gateway <public-ip> tunnel 10.99.1.1 server 10.20.1.10 edge 10.30.0.3 loopback 127.0.0.1"
    assert counts["public IP addresses"] == 1


def test_private_reserved_and_shared_addresses_stay():
    for address in TUNNEL_AND_PRIVATE:
        assert clean("seen " + address + ":8001")[0] == "seen " + address + ":8001", address


def test_an_address_with_a_prefix_length_and_a_port_is_still_found():
    assert clean(PUBLIC + "/32 and " + PUBLIC + ":51820")[0] == "<public-ip>/32 and <public-ip>:51820"


def test_a_version_number_is_not_an_address():
    for text in ("k3s v1.37.1+k3s1", "prometheus 2.55.1", "TLSv1.3", "1.2.3.4.5"):
        assert clean(text)[0] == text, text


def test_the_dataset_addresses_are_data_and_stay():
    public_in_dataset = [a for a in sorted(DATASET) if scrublib.is_public(a)]
    assert public_in_dataset, "the dataset should hold some public addresses, otherwise this test shows nothing"
    line = '"Source IP": "' + public_in_dataset[0] + '"'
    assert clean(line)[0] == line


def test_an_ec2_host_name_an_aws_id_and_a_12_digit_number_are_replaced():
    text = "host ec2-52-14-9-200.us-east-2.compute.amazonaws.com instance i-0123456789abcdef0 vpc-0abc1234 account 123456789012"
    cleaned, counts = clean(text)
    assert cleaned == "host <ec2-host> instance <aws-id> <aws-id> account <12-digit-number>"
    assert (counts["EC2 host names"], counts["AWS ids"], counts["12-digit numbers"]) == (1, 2, 1)


def test_the_last_four_digits_of_the_account_that_the_scan_prints_are_replaced():
    cleaned, counts = clean("CA4 cleanup scan\n  time    : 2026-12-02 03:47 UTC\n  account : ...1234\n  region  : us-east-2\n")
    assert "  account : ...<4-digits>\n" in cleaned and "1234" not in cleaned
    assert counts["account digits"] == 1
    assert clean(cleaned)[0] == cleaned


def test_a_security_group_rule_id_is_an_aws_id():
    assert clean("rules sgr-00e8ce29d89546427, sg-0123abcd and volume/vol-011f38678e40b5a57")[0] == "rules <aws-id>, <aws-id> and volume/<aws-id>"


def test_numbers_that_are_not_12_digits_stay():
    for text in ("1234567890", "12345678901", "1234567890123", "ts 20261202154353", "id=ab12cd34ef56"):
        assert clean(text)[0] == text, text


def test_twelve_digits_after_a_decimal_point_are_a_measurement_and_stay():
    # Found on 5 December 2026: a drill report holds about a thousand times, and about one in a hundred has exactly 12 digits after the point.
    for text in ('"t": 21.123456789012,', '"oldest": 0.123456789012', "[1.123456789012, 622.987654321098]", '"t": -5.123456789012', "21.1234567890123", "21.12345678901"):
        cleaned, counts = clean(text)
        assert cleaned == text, text
        assert counts["12-digit numbers"] == 0, text


def test_a_12_digit_number_is_still_replaced_next_to_a_decimal_point_or_a_dot():
    assert clean("account 123456789012 and 7.5 s")[0] == "account <12-digit-number> and 7.5 s"
    assert clean("arn:aws:iam::123456789012:root")[0] == "arn:aws:iam::<12-digit-number>:root"
    assert clean("12.123456789012 then 123456789012")[0] == "12.123456789012 then <12-digit-number>"
    assert clean("see.123456789012")[0] == "see.<12-digit-number>"
    assert clean("123456789012.5")[0] == "<12-digit-number>.5"


def test_the_name_of_a_home_folder_is_replaced():
    cleaned, counts = clean("NS=ca4 /Users/someone/venv-ca4/bin/python scripts/smoke-test.py and /home/someone/x")
    assert cleaned == "NS=ca4 /Users/<user>/venv-ca4/bin/python scripts/smoke-test.py and /home/<user>/x"
    assert counts["home folder paths"] == 2


def test_this_computers_home_folder_and_name_are_replaced():
    cleaned, counts = clean("see /opt/work/me/file and host Somebodys-MacBook-Air.local", home="/opt/work/me", computers=["Somebodys-MacBook-Air.local", "Somebodys-MacBook-Air"])
    assert cleaned == "see ~/file and host <computer>"
    assert counts["home folder paths"] == 1 and counts["computer names"] == 1


def test_running_it_twice_changes_nothing_the_second_time():
    text = PUBLIC + " /Users/someone/x i-0123456789abcdef0 123456789012 ec2-52-14-9-200.compute-1.amazonaws.com 10.99.1.2"
    once = clean(text)[0]
    assert clean(once)[0] == once


def test_secrets_are_refused():
    assert scrublib.is_refused("-----BEGIN OPENSSH PRIVATE KEY-----\nabc")
    assert scrublib.is_refused("key AKIAABCDEFGHIJKLMNOP")
    assert scrublib.is_refused("[Interface]\nPrivateKey = " + "A" * 43 + "=\n")
    assert scrublib.is_refused("[Peer]\nPresharedKey = " + "B" * 43 + "=\n")


def test_a_wireguard_public_key_is_not_refused():
    assert not scrublib.is_refused("interface: wg0\n  public key: " + "C" * 43 + "=\n")
    assert not scrublib.is_refused("PublicKey = " + "D" * 43 + "=\n")


def test_the_program_scrubs_a_file_in_place_and_refuses_a_file_with_a_key(tmp_path):
    dirty = tmp_path / "dirty.txt"
    dirty.write_text("NS=ca4 /Users/someone/venv-ca4/bin/python scripts/x.py\nserver " + PUBLIC + "\n")
    secret = tmp_path / "secret.txt"
    secret.write_text("PrivateKey = " + "E" * 43 + "=\n")
    script = str(ROOT / "scripts" / "scrub-evidence.py")

    ok = subprocess.run([sys.executable, script, str(dirty)], capture_output=True, text=True)
    assert ok.returncode == 0, ok.stdout + ok.stderr
    assert dirty.read_text() == "NS=ca4 /Users/<user>/venv-ca4/bin/python scripts/x.py\nserver <public-ip>\n"

    bad = subprocess.run([sys.executable, script, str(secret)], capture_output=True, text=True)
    assert bad.returncode == 1
    assert "NOT scrubbed" in bad.stdout
    assert secret.read_text() == "PrivateKey = " + "E" * 43 + "=\n"


def test_the_check_of_make_verify_finds_a_file_that_was_not_cleaned(tmp_path):
    folder = tmp_path / "evidence"
    (folder / "first-site").mkdir(parents=True)
    (folder / "good.txt").write_text("handshake 4 seconds ago\ntunnel 10.99.1.2\n")
    (folder / "first-site" / "bad.txt").write_text("server " + PUBLIC + "\n")
    (folder / "picture.png").write_bytes(b"\x89PNG " + PUBLIC.encode())
    (folder / "key.txt").write_text("PrivateKey = " + "F" * 43 + "=\n")

    unclean, refused = scrublib.findings(folder, DATASET, tmp_path)
    assert [u.split(" ")[0] for u in unclean] == ["evidence/first-site/bad.txt"]
    assert refused == ["evidence/key.txt"]
    assert scrublib.findings(tmp_path / "nothing", DATASET, tmp_path) == ([], [])

