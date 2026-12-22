#!/usr/bin/env python3
"""Benchmark runner. See `bench/run.py --list` and docs/reproduce.md. The code is in bench/sbabench/."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sbabench.__main__ import main  # noqa: E402

if __name__ == "__main__":
    main()
