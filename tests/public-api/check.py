"""Check the all-feature Rust interface against the reviewed snapshot."""

import argparse
import difflib
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "tests/public-api/calcugator.txt"
TARGET = ROOT / "target/public-api"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--toolchain", default="nightly")
    parser.add_argument("--update", action="store_true", help="replace the snapshot")
    args = parser.parse_args()
    subprocess.run(
        [
            "cargo",
            f"+{args.toolchain}",
            "rustdoc",
            "--release",
            "--locked",
            "-p",
            "calcugator",
            "--all-features",
            "--lib",
            "--target-dir",
            TARGET,
            "--",
            "-Z",
            "unstable-options",
            "--output-format",
            "json",
        ],
        cwd=ROOT,
        check=True,
    )
    # Omit blanket and auto-trait implementations. Keep derives and explicit impls.
    current = subprocess.check_output(
        [
            "cargo-public-api",
            "--color=never",
            "-ss",
            "--rustdoc-json",
            TARGET / "doc/calcugator.json",
        ],
        cwd=ROOT,
        text=True,
    )
    if not current.strip():
        sys.exit("No public API found.")
    if args.update:
        BASELINE.write_text(current, encoding="utf-8")
        print(f"Updated {BASELINE.relative_to(ROOT)}")
        return 0
    expected = BASELINE.read_text(encoding="utf-8") if BASELINE.exists() else ""
    if expected != current:
        sys.stdout.writelines(
            difflib.unified_diff(
                expected.splitlines(True),
                current.splitlines(True),
                fromfile="reviewed/calcugator.txt",
                tofile="current/calcugator.txt",
            )
        )
        sys.exit("Public API changed. Review the diff before using --update.")
    print("Calcugator public API matches the reviewed snapshot.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
