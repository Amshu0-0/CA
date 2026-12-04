"""A hint that a program prints must name a command that exists.

CA4 was made from CA3, and two hints came along that CA4 cannot follow: the smoke test ended with "make logs-trace", and an error message said
"make netpol-check". Neither is a target of this Makefile, so a person who typed what the program said got "No rule to make target".
This test reads every text inside the Python and shell programs, finds each "make <name>", and requires <name> to be a target of the Makefile.
"""
import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Words that follow "make" in ordinary English sentences of comments and messages ("to make it traceable", "make sure"), not commands.
ENGLISH = {"it", "this", "that", "them", "sure", "a", "an", "the", "one", "no", "sense", "command"}

PYTHON_PROGRAMS = [path for folder in ("scripts", "producer", "processor", "restapi") for path in sorted((ROOT / folder).rglob("*.py"))
                   if "__pycache__" not in path.parts]
SHELL_PROGRAMS = sorted((ROOT / "scripts").glob("*.sh")) + sorted((ROOT / "edge").rglob("*.sh"))


def names_after_make(text):
    return {name for name in re.findall(r"\bmake ([a-z][a-z0-9-]*)", text) if name not in ENGLISH}


def commands_in_python(path):
    """Every make command named inside a text (a string) of a Python program; comments are not read."""
    names = set()

    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            names |= names_after_make(node.value)

    return names


def commands_in_shell(path):
    return names_after_make(path.read_text())


def makefile_targets():
    return set(re.findall(r"^([a-z][a-z0-9-]*):", (ROOT / "Makefile").read_text(), flags=re.M))


def test_every_command_that_a_program_tells_the_person_to_type_exists():
    targets = makefile_targets()
    named = [(path.relative_to(ROOT).as_posix(), name) for path in PYTHON_PROGRAMS for name in commands_in_python(path)]
    named += [(path.relative_to(ROOT).as_posix(), name) for path in SHELL_PROGRAMS for name in commands_in_shell(path)]
    missing = sorted(f"{file}: make {name}" for file, name in named if name not in targets)

    assert len(named) > 20, "the scan found almost nothing: it is not reading the programs"
    assert not missing, "a program tells the person to run a command that the Makefile does not have: " + "; ".join(missing)


def test_the_scan_catches_a_command_that_does_not_exist(tmp_path):
    """The scan itself: the line that the old smoke test printed must be caught, a sentence in a comment must not."""
    source = tmp_path / "old_smoke_test.py"
    source.write_text('# to make it easy to read\nprint("To follow the same event through the logs:  make logs-trace TRACE=" + trace)\n')

    assert commands_in_python(source) == {"logs-trace"}
    assert "logs-trace" not in makefile_targets()
