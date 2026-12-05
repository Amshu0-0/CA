# What must not be published from a saved output, and how to find it and replace it. Two programs use this file:
#   scripts/scrub-evidence.py   (make scrub)  rewrites the files of evidence/ so that they can be committed to a public repository
#   scripts/verify_ca4.py       (make verify) fails when a file of evidence/ still holds one of these things
# It needs only the standard library.
#
# What is replaced, and by what:
#   a public IPv4 address (not private, not reserved, not an address of the dataset)   <public-ip>
#   an EC2 host name (it holds the machine's public address)                            <ec2-host>
#   an AWS resource id (i-..., vpc-..., sg-..., subnet-..., eni-..., and so on)         <aws-id>
#   a 12-digit number (an AWS account number looks like this)                           <12-digit-number>
#     (not the 12 digits after a decimal point: 21.123456789012 is a time and stays)
#   the last four digits of the account number that the cleanup scan prints             account : ...<4-digits>
#   a path into a home folder (/Users/name, /home/name, this computer's home folder)    /Users/<user>, /home/<user>, ~
#   the name of this computer                                                           <computer>
# What is refused (the file must be deleted, not scrubbed): an AWS access key, a private key of any kind, a WireGuard private or preshared key.
# Running the scrub twice changes nothing the second time.

import ipaddress
import re
import socket
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

IPV4 = re.compile(r"(?<![\w.])(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})(?!\.?\d)")
EC2_HOST = re.compile(r"\bec2-(?:\d{1,3}-){3}\d{1,3}(?:\.[A-Za-z0-9.-]+)?")
AWS_ID = re.compile(r"\b(?:i|vpc|sg|sgr|subnet|eni|eipalloc|eipassoc|rtb|rtbassoc|igw|nat|vol|ami|snap|acl|key|dopt|lt|pcx|vpce)-[0-9a-f]{8,17}\b")
# The cleanup scan prints "account : ...1234", the last four digits of the AWS account number.
ACCOUNT_DIGITS = re.compile(r"(\baccount\s*:\s*\.{3})\d{4}\b")
# A number of exactly 12 digits. The digits after a decimal point are not one: a time such as 21.123456789012 (12 digits after the point)
# is a measurement, not an account number, so a number that follows "digit." is left alone.
TWELVE_DIGITS = re.compile(r"(?<!\d)(?<!\d\.)\d{12}(?!\d)")
SECRET = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b|-----BEGIN [A-Z ]*PRIVATE KEY-----|^\s*(?:PrivateKey|PresharedKey)\s*=\s*[A-Za-z0-9+/]{43}=\s*$", re.M)

# The file types that evidence/ holds as text. Pictures and archives are not read.
TEXT_SUFFIXES = {".txt", ".json", ".md", ".log", ".yml", ".yaml", ".sh", ".conf", ".ini", ".tsv"}
NOT_A_COMPUTER_NAME = {"localhost", "ubuntu", "debian", "docker", "runner", "root", "host"}

NAMES = ("public IP addresses", "EC2 host names", "AWS ids", "12-digit numbers", "account digits", "home folder paths", "computer names")


def dataset_addresses(root=ROOT):
    """The addresses inside the dataset in producer/. They are data of a public dataset, not the addresses of this project."""
    found = set()

    for csv_file in sorted((Path(root) / "producer").glob("*.csv")):
        found |= {m.group(0) for m in IPV4.finditer(csv_file.read_text(errors="replace"))}

    return found


def is_public(address):
    try:
        return ipaddress.ip_address(address).is_global
    except ValueError:
        return False


def computer_names():
    full = socket.gethostname()
    names = {full, full.split(".")[0]}
    return sorted((n for n in names if len(n) >= 5 and n.lower() not in NOT_A_COMPUTER_NAME), key=len, reverse=True)


def scrub(text, dataset=frozenset(), home=None, computers=()):
    """Return (the text with the private things replaced, a dictionary that counts what was replaced)."""
    counts = dict.fromkeys(NAMES, 0)

    def public_ip(m):
        if all(int(g) <= 255 for g in m.groups()) and is_public(m.group(0)) and m.group(0) not in dataset:
            counts["public IP addresses"] += 1
            return "<public-ip>"

        return m.group(0)

    def counted(name, placeholder):
        def replace(m):
            counts[name] += 1
            return placeholder
        return replace

    text = EC2_HOST.sub(counted("EC2 host names", "<ec2-host>"), text)
    text = IPV4.sub(public_ip, text)
    text = AWS_ID.sub(counted("AWS ids", "<aws-id>"), text)
    text = TWELVE_DIGITS.sub(counted("12-digit numbers", "<12-digit-number>"), text)
    text = ACCOUNT_DIGITS.sub(lambda m: counts.__setitem__("account digits", counts["account digits"] + 1) or m.group(1) + "<4-digits>", text)

    for pattern, replacement in ((r"/Users/[\w.-]+", "/Users/<user>"), (r"/home/[\w.-]+", "/home/<user>")):
        text, n = re.subn(pattern, replacement, text)
        counts["home folder paths"] += n

    if home and len(home) > 6 and home in text:
        counts["home folder paths"] += text.count(home)
        text = text.replace(home, "~")

    for name in computers:
        if name in text:
            counts["computer names"] += text.count(name)
            text = text.replace(name, "<computer>")

    return text, counts


def is_refused(text):
    """True when the text holds a secret that must never be published."""
    return bool(SECRET.search(text))


def evidence_files(folder):
    folder = Path(folder)

    if not folder.is_dir():
        return []

    return sorted(p for p in folder.rglob("*") if p.is_file() and p.suffix.lower() in TEXT_SUFFIXES)


def findings(folder, dataset=frozenset(), root=ROOT):
    """For make verify: what a scrub would still change in the files of the folder, and which files hold a secret. Changes nothing."""
    unclean, refused = [], []

    for path in evidence_files(folder):
        text = path.read_text(encoding="utf-8", errors="replace")

        if is_refused(text):
            refused.append(str(path.relative_to(root)))
            continue

        cleaned, counts = scrub(text, dataset)

        if cleaned != text:
            unclean.append(str(path.relative_to(root)) + " (" + ", ".join(str(v) + " " + k for k, v in counts.items() if v) + ")")

    return unclean, refused
