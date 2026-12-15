#!/usr/bin/env python3
"""Launch a temporary cluster and demonstrate failover, partitions, and recovery."""
from pathlib import Path
import argparse
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from integration import run

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--bin-dir", default=str(Path(__file__).resolve().parents[1] / "build"))
args = parser.parse_args()
run(args.bin_dir, demo=True)
