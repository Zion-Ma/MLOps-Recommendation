"""Shared helpers for tests that need PySpark and a Java version Spark 3.5 supports."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SUPPORTED_JAVA = (8, 11, 17)  # Spark 3.5; newer JDKs (e.g. 24) fail at session start


def java_major() -> int | None:
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home) / "bin" / "java") if home else shutil.which("java")
    if not java or not Path(java).exists():
        return None
    try:
        result = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    match = re.search(r'version "(\d+)(?:\.(\d+))?', result.stderr)
    if not match:
        return None
    major = int(match.group(1))
    return int(match.group(2)) if major == 1 and match.group(2) else major


_JAVA = java_major()

# Apply with: pytestmark = SPARK_MARKS
SPARK_MARKS = [
    pytest.mark.spark,
    pytest.mark.skipif(
        _JAVA is None,
        reason="Java not found (Spark tests need Java 17)",
    ),
    pytest.mark.skipif(
        _JAVA is not None and _JAVA not in SUPPORTED_JAVA,
        reason=f"Java {_JAVA} is not supported by Spark 3.5 (use 8, 11 or 17)",
    ),
]
