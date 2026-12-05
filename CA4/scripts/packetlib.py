# Checks of the Integrity Packet (integritypacket.md) and the AI log (ai-guidance-log.md) against the files they point to.
#
# The packet quotes lines out of the files in evidence/, and every quote is a block that starts with a line like  <!-- from: evidence/health.txt -->.
# A script that is not in this folder copied those lines when the packet was made. This file checks, at any later time, that the quotes are still
# real: each quoted line is a line of the file it names, in the same order, so that a quote cannot drift away from its evidence. It also checks that
# every link of the two documents leads to a file that exists and that every file of evidence/ is listed in the packet's index.
#
# It has no input or output of its own except the folder that it is given, so tests/test_packet.py runs it on small made-up folders.
# make verify calls it (scripts/verify_ca4.py).

import re
from pathlib import Path

QUOTE = re.compile(r"<!-- from: (\S+) -->\n```text\n(.*?)\n```", re.S)
LINK = re.compile(r"\]\(([^)\s]+)\)")


def quote_problems(root, text):
    """Each block that the packet quotes from a file: the file exists, and each quoted line is a line of it, in the same order. Returns (problems, quotes, lines)."""
    root, problems, quotes, lines_checked = Path(root), [], 0, 0

    for name, body in QUOTE.findall(text):
        quotes += 1
        file = root / name

        if not file.is_file():
            problems.append(f"{name}: the packet quotes this file and it does not exist")
            continue

        real = [line.rstrip() for line in file.read_text(encoding="utf-8", errors="replace").splitlines()]
        position = 0

        for line in body.splitlines():
            if line.strip() == "...":
                continue

            lines_checked += 1

            try:
                position = real.index(line.rstrip(), position) + 1
            except ValueError:
                problems.append(f"{name}: the quoted line is not in the file (or not in the same order): {line[:70]}")

    return problems, quotes, lines_checked


def link_problems(root, text, document):
    """Every link to a file inside this folder points to a file that exists. Web links, mail links and links that leave the folder are not checked."""
    root, problems = Path(root), []

    for target in LINK.findall(text):
        target = target.split("#")[0]

        if not target or target.startswith(("http", "mailto:", "../")):
            continue

        if not (root / target).exists():
            problems.append(f"{document}: {target}")

    return problems


def index_problems(root, text):
    """Every file of evidence/ is linked from the packet (its index lists them all)."""
    root = Path(root)
    evidence = root / "evidence"

    if not evidence.is_dir():
        return []

    linked = {target.split("#")[0] for target in LINK.findall(text)}
    return [f"{path.relative_to(root).as_posix()}: in evidence/ and not linked from the packet"
            for path in sorted(p for p in evidence.rglob("*") if p.is_file()) if path.relative_to(root).as_posix() not in linked]


def check_documents(root):
    """What make verify asks. Returns None when the packet is not in this folder yet, else (problems, summary)."""
    root = Path(root)
    packet = root / "integritypacket.md"

    if not packet.is_file():
        return None

    problems, summary = [], []
    packet_text = packet.read_text(encoding="utf-8", errors="replace")
    found, quotes, lines = quote_problems(root, packet_text)
    problems += found
    problems += index_problems(root, packet_text)
    summary.append(f"{quotes} quotes, {lines} quoted lines")

    for name in ("integritypacket.md", "ai-guidance-log.md"):
        file = root / name

        if not file.is_file():
            problems.append(f"{name}: missing")
            continue

        problems += link_problems(root, file.read_text(encoding="utf-8", errors="replace"), name)

    return problems, "; ".join(summary)
