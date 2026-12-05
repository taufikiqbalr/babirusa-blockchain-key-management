"""Fail-closed validation of retained pytest JUnit evidence.

This read-only helper does not run tests or convert a known failure into a pass.
Hash/source/environment binding remains the calling runner's responsibility.
"""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET


KNOWN_LEGACY_FAILURE = (
    "tests.test_stage3_recovery::"
    "test_restart_resumes_unfinished_durable_request_without_client_resubmission"
)


class TestReceiptRejected(ValueError):
    pass


def _require(condition, explanation):
    if not condition:
        raise TestReceiptRejected(explanation)


def _count(value, label):
    _require(isinstance(value, str) and len(value) <= 12
             and re.fullmatch(r"[0-9]+", value) is not None,
             "invalid JUnit count: " + label)
    return int(value)


def validate_test_receipt(junit_path, execution, *, expected_tests=None,
                          expected_stage4_tests=None, required_testcase_ids=None):
    """Return honest counts or reject incomplete/inconsistent test evidence.

    ``execution`` is a decoded test_execution.json object, optionally containing
    an ``original_execution`` wrapper for exact reused evidence. The optional
    expected counts/identity inventory bind validation to a known full suite.
    The only admissible failing case is the exact legacy restart timeout below.
    Errors, skips and every other failure are rejected, as is exit/XML mismatch.
    """
    for value, label in ((expected_tests, "expected tests"),
                         (expected_stage4_tests, "expected Stage 4 tests")):
        _require(value is None or type(value) is int and value > 0, "invalid " + label)
    try:
        encoded = Path(junit_path).read_bytes()
        root = ET.fromstring(encoded)
    except (OSError, ET.ParseError, TypeError, ValueError) as exc:
        raise TestReceiptRejected("JUnit evidence is missing or malformed") from exc
    _require(root.tag in {"testsuite", "testsuites"}, "invalid JUnit document root")
    suites = list(root.iter("testsuite"))
    cases = list(root.iter("testcase"))
    _require(bool(suites) and bool(cases), "JUnit test inventory is empty")
    parent = {child: item for item in root.iter() for child in item}
    _require(all(parent.get(case) in suites for case in cases), "testcase outside a testsuite")
    _require(all(parent.get(item) in cases for item in root.iter()
                 if item.tag in {"failure", "error", "skipped"}),
             "terminal disposition outside a testcase")
    identities, dispositions = [], {}
    for case in cases:
        classname, name = case.get("classname"), case.get("name")
        _require(isinstance(classname, str) and bool(classname.strip())
                 and isinstance(name, str) and bool(name.strip()), "testcase identity is incomplete")
        identity = classname + "::" + name
        _require(identity not in dispositions, "duplicate JUnit testcase: " + identity)
        counts = {kind: len(case.findall(kind)) for kind in ("failure", "error", "skipped")}
        _require(sum(counts.values()) <= 1, "testcase contains multiple terminal dispositions")
        disposition = next((kind for kind, number in counts.items() if number), "passed")
        dispositions[identity] = (disposition, case)
        identities.append(identity)
    # A nested suite's counters describe its descendant cases; each summary
    # must agree independently. Aggregate roots may omit counters, as pytest's
    # testsuites root does, but partially present summaries are rejected.
    for summary in [*suites, *([root] if root.tag == "testsuites" and any(
            name in root.attrib for name in ("tests", "failures", "errors", "skipped")) else [])]:
        descendants = list(summary.iter("testcase"))
        expected = {"tests": len(descendants),
            "failures": sum(bool(case.findall("failure")) for case in descendants),
            "errors": sum(bool(case.findall("error")) for case in descendants),
            "skipped": sum(bool(case.findall("skipped")) for case in descendants)}
        for field, number in expected.items():
            _require(_count(summary.get(field), field) == number,
                     "JUnit summary differs from testcase dispositions: " + field)
        if "disabled" in summary.attrib:
            _require(_count(summary.get("disabled"), "disabled") == 0,
                     "disabled tests cannot satisfy validation")
    _require(expected_tests is None or len(cases) == expected_tests,
             "JUnit inventory count differs from the expected complete suite")
    stage4 = [identity for identity in identities if identity.split("::", 1)[0].startswith("tests.test_stage4")]
    _require(expected_stage4_tests is None or len(stage4) == expected_stage4_tests,
             "JUnit Stage 4 inventory differs from the expected complete suite")
    if required_testcase_ids is not None:
        required = list(required_testcase_ids)
        _require(all(isinstance(identity, str) and identity for identity in required)
                 and len(set(required)) == len(required), "invalid required testcase inventory")
        _require(set(required) == set(identities), "JUnit testcase identities differ from the required inventory")
    failures = []
    for identity, (disposition, case) in dispositions.items():
        _require(disposition != "error", "test error is not an admissible known timing failure: " + identity)
        _require(disposition != "skipped", "skipped test cannot satisfy validation: " + identity)
        if disposition == "failure":
            _require(identity == KNOWN_LEGACY_FAILURE
                     and "assert time.monotonic() < deadline" in (case.find("failure").text or ""),
                     "test failure is outside the exact retained legacy timeout: " + identity)
            failures.append(identity)
    _require(len(failures) <= 1, "more than one retained timing failure")
    _require(isinstance(execution, dict), "test execution metadata is absent")
    original = execution
    wrappers = 0
    while "original_execution" in original:
        _require("exit_code" not in original and wrappers < 16,
                 "ambiguous or excessive reused-execution wrappers")
        original = original["original_execution"]
        _require(isinstance(original, dict), "invalid original test execution metadata")
        wrappers += 1
    command, exit_code = original.get("command"), original.get("exit_code")
    _require(isinstance(command, list) and command and all(isinstance(arg, str) and arg for arg in command),
             "original test command is missing")
    _require(type(exit_code) is int and exit_code in (0, 1), "test execution did not complete normally")
    _require(exit_code == (1 if failures else 0), "pytest exit status disagrees with retained JUnit results")
    return {"tests_attempted": len(cases), "tests_passed": len(cases)-len(failures),
        "tests_failed_known_legacy": len(failures), "known_legacy_test_failures": failures,
        "tests_failed_stage4": 0, "stage4_tests_attempted": len(stage4),
        "stage4_tests_passed": len(stage4), "tests_errors": 0, "tests_skipped": 0,
        "all_tests_passed": not failures, "original_exit_code": exit_code,
        "reused_execution_wrappers": wrappers,
        "junit_sha256": sha256(encoded).hexdigest(),
        "testcase_inventory_sha256": sha256(json.dumps(sorted(identities), separators=(",", ":")).encode()).hexdigest(),
        "scope": "test evidence validation; a known failure remains a failure; no tests rerun"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--junit", required=True)
    parser.add_argument("--execution", required=True)
    parser.add_argument("--expected-tests", type=int)
    parser.add_argument("--expected-stage4-tests", type=int)
    args = parser.parse_args(argv)
    execution = json.loads(Path(args.execution).read_text())
    report = validate_test_receipt(args.junit, execution, expected_tests=args.expected_tests,
                                   expected_stage4_tests=args.expected_stage4_tests)
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
