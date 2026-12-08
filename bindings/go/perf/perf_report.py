#!/usr/bin/env python3
"""Go perf adapter for the shared report renderer."""

import importlib.util
import sys
from pathlib import Path


SHARED_REPORT = Path(__file__).resolve().parents[2] / "python" / "perf" / "perf_report.py"
SPEC = importlib.util.spec_from_file_location("zlink_shared_perf_report", SHARED_REPORT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError(f"cannot load shared perf report: {SHARED_REPORT}")
REPORT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REPORT)

# The shared renderer already selects this classifier only for --suite multi.
# Keep the classifier on basename tokens so single and multi can share names.
REPORT.ECHO_MULTI_PATTERNS = {
    "DEALER_ROUTER",
    "DEALER_ROUTER_SENDSEND",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_SENDSEND",
    "ROUTER_ROUTER_REQREP",
    "STREAM",
}


if __name__ == "__main__":
    REPORT.main(sys.argv[1:])
