# "make scrub": remove from the saved evidence what must not be published, so that evidence/ can be committed to a public repository.
#
#   make scrub                                          every text file in evidence/, in every sub-folder
#   python3 scripts/scrub-evidence.py FILE [FILE ...]   only the files named
#
# Most commands of this folder already replace the gateway's and the server's public addresses before they save a file. This program is for the rest:
# output that you saved yourself with "| tee evidence/NAME.txt" (make echoes the command with your home folder in it), and anything that a tool printed
# before it knew an address. It rewrites each file in place and prints what it changed. What it replaces, and what it refuses, is written at the top of
# scripts/scrublib.py. "make verify" runs the same test on evidence/, so a file that was not scrubbed is reported there.
# A file that holds an access key or a private key is not scrubbed: delete it. The exit code is 1 when a file was refused.

import sys
from pathlib import Path

import scrublib

ROOT = scrublib.ROOT
names = sys.argv[1:] or [str(p) for p in scrublib.evidence_files(ROOT / "evidence")]


def shown(path):
    """The name as it is printed: relative to this folder, so that no home folder appears in the output."""
    try:
        return str(Path(path).resolve().relative_to(ROOT))
    except ValueError:
        return str(path)


if not names:
    print("evidence/ holds no text file yet, so there is nothing to scrub.")
    sys.exit(0)

dataset = scrublib.dataset_addresses(ROOT)
home, computers = str(Path.home()), scrublib.computer_names()
refused, changed, looked = [], 0, 0

for name in names:
    path = Path(name)

    if not path.is_file():
        print(shown(name) + ": not a file, skipped")
        continue

    looked += 1
    original = path.read_text(encoding="utf-8", errors="replace")

    if scrublib.is_refused(original):
        refused.append(name)
        print(shown(name) + ": holds an access key or a private key. NOT scrubbed. Delete this file.")
        continue

    cleaned, counts = scrublib.scrub(original, dataset, home, computers)

    if cleaned != original:
        path.write_text(cleaned, encoding="utf-8")
        changed += 1
        print(shown(name) + ": changed (" + ", ".join(str(v) + " " + k for k, v in counts.items() if v) + ")")
    else:
        print(shown(name) + ": nothing to change")

print("\n" + str(looked - len(refused)) + " files looked at, " + str(changed) + " changed" + (", " + str(len(refused)) + " refused" if refused else ""))
sys.exit(1 if refused else 0)
