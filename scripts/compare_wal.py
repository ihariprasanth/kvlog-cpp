#!/usr/bin/env python3
"""Compare two Release kvlog_bench binaries without overwriting repo data."""
import argparse
import csv
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile


def measure(binary, scratch):
    # kvlog_bench writes relative CSVs and uses a fixed directory under
    # temp_directory_path(). Give each run a fresh working *and* temp dir.
    with tempfile.TemporaryDirectory(prefix="kvlog-wal-", dir=scratch) as folder:
        work = Path(folder)
        temp = work / "temp"
        temp.mkdir()
        env = {**os.environ, "TMPDIR": str(temp), "TMP": str(temp), "TEMP": str(temp)}
        subprocess.run([str(binary)], cwd=work, env=env, check=True,
                       stdout=subprocess.DEVNULL)
        with (work / "data/results/engine_bench.csv").open(newline="") as handle:
            return list(csv.DictReader(handle))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--runs", type=int, default=9)
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    binaries = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
    scratch = args.scratch.resolve() if args.scratch else None
    if scratch and not scratch.is_dir():
        parser.error("--scratch must be an existing directory")

    # Warm each executable once; alternate AB and BA to reduce order bias.
    for binary in binaries.values():
        measure(binary, scratch)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["run", "position", "variant", "engine", "put_ops_s",
                     "bytes_before_compact", "bytes_after_compact", "write_amp"])
    numbers = {}
    for run in range(1, args.runs + 1):
        order = ("baseline", "candidate") if run % 2 else ("candidate", "baseline")
        for position, variant in enumerate(order, start=1):
            for row in measure(binaries[variant], scratch):
                numbers.setdefault((variant, row["engine"]), []).append(float(row["put_ops_s"]))
                writer.writerow([run, position, variant, row["engine"], row["put_ops_s"],
                                 row["bytes_before_compact"], row["bytes_after_compact"], row["write_amp"]])
    for (variant, engine), values in numbers.items():
        print(f"{variant:9s} {engine:12s} median {statistics.median(values):,.1f} PUT/s "
              f"(range {min(values):,.1f}–{max(values):,.1f})", file=sys.stderr)


if __name__ == "__main__":
    main()
