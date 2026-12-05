# The checks of the Integrity Packet (scripts/packetlib.py): a quoted line must be a real line of its evidence file, a link must lead to a file, and every
# evidence file must be listed. Small made-up folders; no cluster.
import packetlib


def make_root(tmp_path, evidence=None):
    root = tmp_path / "CA4"
    (root / "evidence").mkdir(parents=True)

    for name, body in (evidence or {"health.txt": "HEALTH  2026-12-04\n\n  Edge containers   both running\n  Tunnel handshake   8 seconds ago\nVERDICT: OPERATING - every signal is fine.\n"}).items():
        path = root / "evidence" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)

    return root


def block(name, *lines):
    return f"<!-- from: evidence/{name} -->\n```text\n" + "\n".join(lines) + f"\n```\n\n📄 [View the full text file: {name}](evidence/{name})\n"


def test_a_quote_of_real_lines_in_the_same_order_is_fine_and_the_dots_are_skipped(tmp_path):
    root = make_root(tmp_path)
    text = block("health.txt", "  Edge containers   both running", "...", "VERDICT: OPERATING - every signal is fine.")
    problems, quotes, lines = packetlib.quote_problems(root, text)

    assert problems == [] and quotes == 1 and lines == 2


def test_a_line_that_is_not_in_the_file_is_found(tmp_path):
    root = make_root(tmp_path)
    problems, _, _ = packetlib.quote_problems(root, block("health.txt", "VERDICT: DEGRADED - every signal is fine."))

    assert len(problems) == 1 and "not in the file" in problems[0]


def test_a_quote_that_changes_the_order_of_the_lines_is_found(tmp_path):
    root = make_root(tmp_path)
    problems, _, _ = packetlib.quote_problems(root, block("health.txt", "VERDICT: OPERATING - every signal is fine.", "  Edge containers   both running"))

    assert len(problems) == 1 and "same order" in problems[0]


def test_a_quote_of_a_file_that_does_not_exist_is_found(tmp_path):
    root = make_root(tmp_path)
    problems, quotes, _ = packetlib.quote_problems(root, block("gone.txt", "anything"))

    assert quotes == 1 and "does not exist" in problems[0]


def test_trailing_spaces_in_the_file_do_not_matter(tmp_path):
    root = make_root(tmp_path, {"a.txt": "one   \ntwo\n"})
    problems, _, _ = packetlib.quote_problems(root, block("a.txt", "one", "two"))

    assert problems == []


def test_links_to_files_in_the_folder_must_exist_and_other_links_are_not_checked(tmp_path):
    root = make_root(tmp_path)
    (root / "runbook.md").write_text("x")
    text = "[a](runbook.md#section-3) [b](evidence/health.txt) [c](https://example.org/x) [d](../.github/workflows/ci.yml) [e](evidence/missing.txt) [f](mailto:a@b.c)"

    assert packetlib.link_problems(root, text, "integritypacket.md") == ["integritypacket.md: evidence/missing.txt"]


def test_an_evidence_file_that_the_packet_does_not_link_is_found(tmp_path):
    root = make_root(tmp_path, {"a.txt": "1\n", "sub/b.txt": "2\n"})
    problems = packetlib.index_problems(root, "see [a](evidence/a.txt)")

    assert problems == ["evidence/sub/b.txt: in evidence/ and not linked from the packet"]


def test_without_a_packet_the_check_has_nothing_to_do(tmp_path):
    assert packetlib.check_documents(make_root(tmp_path)) is None


def test_a_whole_packet_that_is_right_has_no_problems_and_a_wrong_one_has(tmp_path):
    root = make_root(tmp_path)
    good = "# Packet\n\n" + block("health.txt", "VERDICT: OPERATING - every signal is fine.") + "\n[log](ai-guidance-log.md)\n"
    (root / "integritypacket.md").write_text(good)
    (root / "ai-guidance-log.md").write_text("# Log\n")
    problems, summary = packetlib.check_documents(root)

    assert problems == [] and "1 quotes, 1 quoted lines" in summary

    (root / "integritypacket.md").write_text(good.replace("OPERATING", "STOPPED", 1))
    problems, _ = packetlib.check_documents(root)

    assert len(problems) == 1 and "not in the file" in problems[0]
