"""Print failed pytest cases from a JUnit XML file as GitHub Actions error annotations.

Annotations are readable through the checks API and on the run page, unlike raw job logs.
Usage: python scripts/junit_annotations.py junit.xml
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ET


def escape(text: str) -> str:
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main(path: str) -> int:
    failed = 0
    for case in ET.parse(path).getroot().iter("testcase"):
        for kind in ("failure", "error"):
            node = case.find(kind)
            if node is None:
                continue
            failed += 1
            name = f"{case.get('classname')}::{case.get('name')}"
            detail = (node.text or node.get("message") or "")[-3000:]
            file = case.get("file") or case.get("classname", "").replace(".", "/") + ".py"
            print(f"::error file={file},title={kind} {name}::{escape(detail)}")
    print(f"{failed} failed test case(s) in {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
