"""Quality report generator."""

import json
import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

REPORT_DIR = os.environ.get("QUALITY_REPORT_DIR", "/opt/airflow/data/quality_reports")


def generate_quality_report(check_results=None, **kwargs):
    """Generate a quality report from check results.

    Args:
        check_results: List of check dicts from run_all_checks().
                       If None, runs checks first.
    """
    if check_results is None:
        from quality.checks import run_all_checks
        check_results = run_all_checks()

    total = len(check_results)
    passed = sum(1 for c in check_results if c["passed"])
    failed = total - passed

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "total_checks": total,
            "passed": passed,
            "failed": failed,
            "pass_rate": f"{(passed/total*100):.1f}%" if total > 0 else "N/A",
        },
        "checks": check_results,
    }

    os.makedirs(REPORT_DIR, exist_ok=True)
    filename = f"quality_report_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    filepath = os.path.join(REPORT_DIR, filename)

    with open(filepath, "w") as f:
        json.dump(report, f, indent=2, default=str)

    logger.info(f"Quality report saved: {filepath}")
    logger.info(f"Summary: {passed}/{total} checks passed ({failed} failed)")

    return report