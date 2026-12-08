"""Render Rust single reports with the shared tables and RESULT aggregation."""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "python" / "perf"))
import perf_report


def effective_options(args, section):
    return [
        f"## Effective Options ({section})",
        "- lang: rust",
        "- suite: single",
        f"- runs: {args.runs}",
        f"- patterns: {args.patterns}",
        f"- transports: {args.transports}",
        f"- msg_sizes: {args.msg_sizes}",
        f"- pin_cpu: {args.pin_cpu}",
        f"- duration_seconds: {args.duration}",
        f"- timeout_seconds: {args.timeout}",
        f"- io_threads: {args.io_threads or '1'}",
        f"- batch override (N or N_rr): {args.batch or 'size-based defaults'}",
        f"- part_count: {args.part_count}",
        f"- sndtimeo_ms: {args.sndtimeo_ms}",
        f"- rcvtimeo_ms: {args.rcvtimeo_ms}",
        "",
    ]


def main():
    parser = argparse.ArgumentParser()
    perf_report.add_common_report_args(parser)
    parser.add_argument("--io-threads", required=True)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--part-count", required=True)
    parser.add_argument("--timeout", required=True)
    parser.add_argument("--socket-options", type=Path, required=True)
    args = parser.parse_args()

    def socket_options(_patterns, _sizes):
        yield "## Socket Options"
        yield "| Pattern | Transport | Size (B) | Endpoint | SNDHWM | RCVHWM | Batch size (N or N_rr) |"
        yield "|---------|-----------|----------|----------|--------|--------|------------------------|"
        for row in dict.fromkeys(args.socket_options.read_text().splitlines()):
            yield "| " + " | ".join(row.split(",")[1:]) + " |"

    # The shared renderer is also used by other suites. Override its two
    # single report sections in this invocation only.
    perf_report._single_effective_options = effective_options
    perf_report.single_auto_hwm_detail_lines = socket_options
    return perf_report.render_single_report(args)


if __name__ == "__main__":
    sys.exit(main())
