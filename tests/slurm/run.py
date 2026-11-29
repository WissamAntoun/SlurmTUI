#!/usr/bin/env python3
"""Build and run one container per Slurm major release (host needs only Python/Docker)."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
VERSIONS = json.loads((Path(__file__).with_name("versions.json")).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series", nargs="*", help="e.g. 21.08 26.11; default: all")
    parser.add_argument("--list", action="store_true", help="print the version matrix")
    args = parser.parse_args()
    if args.list:
        print(json.dumps(VERSIONS, indent=2))
        return 0
    unknown = set(args.series) - {entry["series"] for entry in VERSIONS}
    if unknown:
        parser.error("unknown series: " + ", ".join(sorted(unknown)))
    failed = []
    for entry in VERSIONS:
        if args.series and entry["series"] not in args.series:
            continue
        tag = "slurmtui-test:" + entry["series"]
        results = ROOT / "test-results" / entry["series"]
        results.mkdir(parents=True, exist_ok=True)
        print("Testing Slurm " + entry["version"], flush=True)
        try:
            subprocess.run([
                "docker", "build", "--tag", tag,
                "--file", "tests/slurm/Dockerfile",
                "--build-arg", "SLURM_VERSION=" + entry["version"],
                "--build-arg", "SLURM_SHA256=" + entry["sha256"], ".",
            ], cwd=ROOT, check=True)
            subprocess.run([
                "docker", "run", "--rm", "--init", "--hostname", "slurmtest",
                "--mount", "type=bind,source=" + str(results) + ",target=/results",
                "--env", "SLURMTUI_ARTIFACT_DIR=/results", tag,
                "python", "-m", "pytest", "-q", "--junitxml=/results/pytest.xml",
            ], cwd=ROOT, check=True)
        except subprocess.CalledProcessError:
            failed.append(entry["series"])
    if failed:
        print("Failed series: " + ", ".join(failed), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
