#!/usr/bin/env python3
"""Verify recorded exits, exact case selections, and the published log inventory."""
import hashlib
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent


def read_json(path):
    return json.loads((ROOT / path).read_text())


def log(path):
    return re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", (ROOT / path).read_text())


manifest = read_json("manifest.json")
actual = {str(p.relative_to(ROOT)) for p in ROOT.rglob("*") if p.is_file()
          and p.name != "manifest.json" and "__pycache__" not in p.parts}
assert actual == set(manifest), (actual - set(manifest), set(manifest) - actual)
for path, expected in manifest.items():
    assert hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == expected, path

for name, count in [("native-complete-default", 247),
                    ("native-complete-autogates", 247),
                    ("memory-count-complete", 8)]:
    assert read_json(f"logs/{name}.json")["exit"] == 0
    text = log(f"logs/{name}.log")
    assert text.rstrip().endswith(f"{count} test(s) passed"), name
    assert "[ FAIL ]" not in text, name
    # Forked child tests can emit their own PASS lines. The final KJ summary
    # counts the complete target; counting every PASS line would overstate it.
    print(f"PASS {name}: {count}/{count}")

for directory, repetitions, negative in [("lifetime-once", 1, False),
                                         ("lifetime-30", 30, False),
                                         ("old-rule-controls", 1, True)]:
    report = read_json(f"logs/{directory}/result.json")
    assert report["complete"] and report["repeats"] == repetitions
    assert len(report["cases"]) == 4 and len(report["runs"]) == repetitions * 4
    assert {(r["repeat"], r["case"]) for r in report["runs"]} == {
        (repeat, case) for repeat in range(1, repetitions + 1) for case in range(1, 5)}
    for row in report["runs"]:
        text = log(f"logs/{directory}/{row['log']}")
        case = report["cases"][row["case"] - 1]
        assert case["name"] in text and text.count("[ TEST ]") == 1
        assert row["exit"] == int(negative), row
        assert text.count("[ FAIL ]") == int(negative), row
        assert text.count("[ PASS ]") == int(not negative), row
        if negative:
            assert "refusedSize.load() == 0" in text, row
        assert row["expected_result"], row
    print(f"PASS {directory}: {len(report['runs'])} expected results")

units = read_json("logs/v8-isolated/result.json")
assert units["complete"] and len(units["tests"]) == len(units["results"]) == 10
assert {r["test"] for r in units["results"]} == set(units["tests"])
for row in units["results"]:
    text = log(f"logs/v8-isolated/{row['log']}")
    assert row["exit"] == 0 and row["passed"]
    assert row["test"] in text and "[  PASSED  ] 1 test." in text
print("PASS V8 ArrayBuffer units: 10/10, one process per case")

candidate = read_json("logs/candidate-source.json")
control = read_json("logs/old-rule-mutation.json")
restored = read_json("logs/restored-candidate.json")
assert control["state"] == "restored" and control["replacement_count"] == 2
assert control["original_sha256"] == candidate["native_source_sha256"][
    "src/workerd/threaded/threaded-server.c++"]
assert restored["head"] == candidate["head"] and restored["worktree_clean"]
assert restored["threaded_binary_sha256"] == candidate["binary_sha256"][
    "threaded-server-test_binary"]
assert control["binary_sha256"] != restored["threaded_binary_sha256"]
print("PASS source restored and original candidate binary reproduced")

for name, code in [("toolchain-build", 125), ("native-test-build", 8),
                   ("v8-array-buffer-unit", 133), ("resize-test-runtime", 1)]:
    assert read_json(f"logs/{name}.json")["exit"] == code, name
    print(f"RETAINED {name}: exit {code}")
assert "exit status 36" in log("logs/resize-test-runtime.log")
print(f"PASS manifest: {len(manifest)} files")
