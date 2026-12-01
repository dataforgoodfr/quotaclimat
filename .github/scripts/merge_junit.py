"""Merge the junit xml files of several pytest runs into one testsuite.

Usage: python merge_junit.py <output> <input> [<input> ...]
Used by the coverage_and_reporting job of .github/workflows/test.yml, whose coverage comment
reads a single junit file.
"""

import sys
import xml.etree.ElementTree as ET

COUNTS = ("tests", "errors", "failures", "skipped")


def merge(output: str, inputs: list[str]) -> None:
    trees = [ET.parse(path) for path in inputs]
    suites = [tree.getroot().find("testsuite") for tree in trees]
    merged = suites[0]
    for suite in suites[1:]:
        for attribute in COUNTS:
            total = int(merged.get(attribute, 0)) + int(suite.get(attribute, 0))
            merged.set(attribute, str(total))
        total_time = float(merged.get("time", 0)) + float(suite.get("time", 0))
        merged.set("time", f"{total_time:.3f}")
        merged.extend(list(suite))
    trees[0].write(output, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    merge(sys.argv[1], sys.argv[2:])
