"""Assemble deterministic acceptance report and CLI."""

from __future__ import annotations

import argparse
import json
import platform
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .scenarios import run_backpressure_drill, run_ownership_drill
from .simulation import SloConfig, run_slo_scenario

DEFAULT_REPORT = Path("artifacts/af-xdp-acceptance-report.json")


def build_report() -> Dict[str, Any]:
    started = time.perf_counter()
    ownership = run_ownership_drill()
    backpressure = run_backpressure_drill()
    baseline = run_slo_scenario(SloConfig(), switched=False)
    switched = run_slo_scenario(SloConfig(), switched=True)

    throughput_ratio = switched["throughput_pps"] / baseline["throughput_pps"]
    p99_ratio = switched["p99_latency_seconds"] / baseline["p99_latency_seconds"]
    loss_rate = switched["losses"] / switched["packets"]
    switch_duration = switched["switch_duration_seconds"] or 0.0
    unaffected_p99_ratio = (
        switched["unaffected_p99_seconds"] / baseline["p99_latency_by_queue"]["q-vni-200"]
    )
    peak_total_bytes = max(
        ownership["budget"]["peak_total_bytes"],
        backpressure["budget"]["peak_total_bytes"],
        baseline["budget_usage"]["peak_total_bytes"],
        switched["budget_usage"]["peak_total_bytes"],
    )

    memory_within_limits = all(
        drill["budget"]["total_bytes"] <= drill["budget"]["limit_total_bytes"]
        and drill["budget"]["ring_bytes"] <= drill["budget"]["limit_ring_bytes"]
        and drill["budget"]["pending_reference_count"]
        <= drill["budget"]["limit_pending_references"]
        for drill in (ownership, backpressure)
    ) and all(
        scenario["budget_usage"]["total_bytes"]
        <= scenario["budget_usage"]["limit_total_bytes"]
        and scenario["budget_usage"]["ring_bytes"]
        <= scenario["budget_usage"]["limit_ring_bytes"]
        for scenario in (baseline, switched)
    )

    checks = {
        "switch_within_one_second": switch_duration < 1.0,
        "throughput_at_least_80_percent": throughput_ratio >= 0.80,
        "switch_loss_below_0_01_percent": loss_rate < 0.0001,
        "p99_increase_at_most_10_percent": p99_ratio <= 1.10,
        "memory_within_hard_limits": memory_within_limits,
        "unaffected_vni_keeps_forwarding": (
            switched["unaffected_forwarded"] == switched["unaffected_packets"]
            and switched["unaffected_losses"] == 0
            and unaffected_p99_ratio <= 1.10
        ),
    }
    overall_ok = all(checks.values()) and ownership["ok"] and backpressure["ok"]

    return {
        "tool": "af-xdp-umem-queue-validator",
        "ok": overall_ok,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "elapsed_seconds": time.perf_counter() - started,
        "requirements": {
            "switch_max_seconds": 1.0,
            "throughput_ratio_min": 0.8,
            "loss_rate_max_exclusive": 0.0001,
            "p99_ratio_max": 1.1,
            "memory_categories": [
                "UMEM frames",
                "frame descriptors/rings",
                "completion ring",
                "pending release references",
            ],
        },
        "ownership_drill": ownership,
        "backpressure_drill": backpressure,
        "slo": {
            "checks": checks,
            "details": {
                "baseline": baseline,
                "switched": switched,
                "unaffected_queue": switched["unaffected_queue"],
                "unaffected_packets": switched["unaffected_packets"],
                "unaffected_forwarded": switched["unaffected_forwarded"],
                "unaffected_losses": switched["unaffected_losses"],
            },
            "metrics": {
                "baseline_throughput_pps": baseline["throughput_pps"],
                "switched_throughput_pps": switched["throughput_pps"],
                "throughput_ratio": throughput_ratio,
                "baseline_p99_seconds": baseline["p99_latency_seconds"],
                "switched_p99_seconds": switched["p99_latency_seconds"],
                "p99_ratio": p99_ratio,
                "loss_rate": loss_rate,
                "switch_duration_seconds": switch_duration,
                "peak_total_bytes": peak_total_bytes,
                "unaffected_p99_ratio": unaffected_p99_ratio,
            },
        },
    }


def write_report(report: Dict[str, Any], output_path: Path) -> Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_suffix(output_path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False), encoding="utf-8")
    temporary.replace(output_path)
    return output_path


def run_acceptance_report(
    write: bool = True,
    output_path: Optional[Path] = None,
) -> Dict[str, Any]:
    report = build_report()
    if write:
        write_report(report, output_path or DEFAULT_REPORT)
    return report


def print_summary(report: Dict[str, Any], report_path: Optional[Path] = None) -> None:
    metrics = report["slo"]["metrics"]
    checks = report["slo"]["checks"]
    print("AF_XDP UMEM generation ownership acceptance")
    print(f"overall: {'PASS' if report['ok'] else 'FAIL'}")
    print(
        f"switch={metrics['switch_duration_seconds']:.6f}s (limit 1.0s) "
        f"throughput_ratio={metrics['throughput_ratio']:.4f} (>=0.80) "
        f"loss_rate={metrics['loss_rate']:.10f} (<0.0001) "
        f"p99_ratio={metrics['p99_ratio']:.4f} (<=1.10)"
    )
    print(
        f"unaffected {report['slo']['details']['unaffected_queue']} "
        f"p99_ratio={metrics['unaffected_p99_ratio']:.4f} checks={checks}"
    )
    print(
        f"ownership_drill={report['ownership_drill']['ok']} "
        f"backpressure_drill={report['backpressure_drill']['ok']} "
        f"peak_total_bytes={int(metrics['peak_total_bytes'])}"
    )
    if report_path is not None:
        print(f"report: {report_path.resolve()}")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="AF_XDP UMEM queue ownership validator")
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT, help="JSON report path")
    parser.add_argument("--no-write", action="store_true", help="do not write the JSON report")
    parser.add_argument("--strict", action="store_true", help="exit non-zero when checks fail")
    args = parser.parse_args(argv)
    report = run_acceptance_report(write=not args.no_write, output_path=args.output)
    print_summary(report, None if args.no_write else args.output)
    if args.strict and not report["ok"]:
        return 1
    return 0
