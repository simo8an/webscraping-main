"""
Simple data lineage tracker.

Writes a JSON file per pipeline run containing:
  - run_id: str (Airflow run_id)
  - timestamp: ISO 8601
  - source_files: list of Bronze files read
  - output_files: list of Silver/Gold files written
  - transformations: list of transformation names applied
  - row_counts: {"input": int, "output": int, "dropped": int}
  - quality_checks: dict of check results

Stored in: data/governance/lineage_{run_id}.json
"""

import json
import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

LINEAGE_DIR = os.environ.get("LINEAGE_DIR", "/opt/airflow/data/governance")


def record_lineage(
    run_id,
    source_files=None,
    output_files=None,
    transformations=None,
    row_counts=None,
    quality_checks=None,
    extra=None,
):
    """Record lineage information for a pipeline run."""
    lineage = {
        "run_id": run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source_files": source_files or [],
        "output_files": output_files or [],
        "transformations": transformations or [],
        "row_counts": row_counts or {"input": 0, "output": 0, "dropped": 0},
        "quality_checks": quality_checks or {},
    }
    if extra:
        lineage.update(extra)

    os.makedirs(LINEAGE_DIR, exist_ok=True)
    filename = f"lineage_{run_id}.json"
    filepath = os.path.join(LINEAGE_DIR, filename)

    with open(filepath, "w") as f:
        json.dump(lineage, f, indent=2, default=str)

    logger.info(f"Lineage recorded: {filepath}")
    return lineage


def load_lineage(run_id):
    """Load lineage record for a given run_id."""
    filepath = os.path.join(LINEAGE_DIR, f"lineage_{run_id}.json")
    if os.path.exists(filepath):
        with open(filepath, "r") as f:
            return json.load(f)
    return None


def list_lineage_runs():
    """List all recorded lineage run IDs."""
    if not os.path.exists(LINEAGE_DIR):
        return []
    return sorted(
        f.replace("lineage_", "").replace(".json", "")
        for f in os.listdir(LINEAGE_DIR)
        if f.startswith("lineage_") and f.endswith(".json")
    )