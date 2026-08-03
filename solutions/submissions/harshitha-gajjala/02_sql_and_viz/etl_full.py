"""
Pillar 2 — Task 2.2: full ETL pipeline (projects + employees + transactions).

Reuses the Pillar 1 cleaning logic (load_projects/transform_projects,
load_employees/clean_employees) rather than duplicating it, then adds the
transactions load/enrich/write steps required here.

Run: python solutions/submissions/harshitha-gajjala/02_sql_and_viz/etl_full.py
Output: outputs/results/harshitha-gajjala/02_sql_and_viz/
"""

import os
import time
import json
import logging
import importlib.util
from datetime import datetime

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):  # etl_full.py -> 02_sql_and_viz -> harshitha-gajjala -> submissions -> solutions -> repo root
    BASE_DIR = os.path.dirname(BASE_DIR)

DATA_DIR = os.path.join(BASE_DIR, "datasets")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "02_sql_and_viz")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Load Pillar 1's etl_pipeline.py by path (folder names start with digits, so
# it can't be imported as a normal dotted package).
_PILLAR1_PATH = os.path.join(
    BASE_DIR, "solutions", "submissions", "harshitha-gajjala", "01_foundations", "etl_pipeline.py"
)
_spec = importlib.util.spec_from_file_location("pillar1_etl", _PILLAR1_PATH)
pillar1_etl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pillar1_etl)


# ==============================================================================
# TASK 2.2 — Load and enrich transactions.json
# ==============================================================================

def load_transactions(filepath: str) -> pd.DataFrame:
    """
    Load transactions.json (a flat list of transaction dicts) into a DataFrame.

    Null-handling decisions (documented per assessment requirement):
      - amount (740 nulls): kept as NaN here — the raw value is genuinely
        unknown, and coercing it to 0 at load time would silently understate
        real spend in any aggregation done before enrichment. enrich_transactions()
        adds `amount_aed` with nulls -> 0.0 for aggregation-safe use downstream,
        while this raw `amount` column preserves the fact that it was missing.
      - approved_by (2,444 nulls): kept as NaN — a transaction can legitimately
        have no approver yet (pending approval workflow). `is_approved` is
        derived from this in enrich_transactions() rather than dropping or
        imputing a fake approver.
    """
    logger.info("Loading transactions data...")
    with open(filepath, "r", encoding="utf-8") as f:
        records = json.load(f)
    df = pd.DataFrame.from_records(records)  # already flat — one dict per transaction
    df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")
    logger.info(f"Loaded {len(df)} transaction rows")
    return df


def enrich_transactions(
    transactions: pd.DataFrame,
    projects: pd.DataFrame,
    employees: pd.DataFrame,
) -> pd.DataFrame:
    """
    Enrich transactions with project and (current) employee context.

    Uses explicit on=/how= merges (left joins, keyed on the natural IDs) so
    row count cannot silently multiply — projects.project_id and
    employees.employee_id are both unique, so these are true 1:many joins.
    """
    logger.info("Enriching transactions...")

    enriched = transactions.merge(
        projects[["project_id", "project_name", "department"]],
        on="project_id",
        how="left",
    )
    enriched = enriched.merge(
        employees[["employee_id", "full_name"]].rename(
            columns={"employee_id": "approved_by", "full_name": "approver_full_name"}
        ),
        on="approved_by",
        how="left",
    )

    enriched["is_approved"] = enriched["approved_by"].notna()
    enriched["amount_aed"] = pd.to_numeric(enriched["amount"], errors="coerce").fillna(0.0)
    enriched["transaction_year_month"] = enriched["transaction_date"].dt.strftime("%Y-%m")

    if len(enriched) != len(transactions):
        raise AssertionError(
            f"Row count changed during enrichment ({len(transactions)} -> {len(enriched)}) "
            "— a join key is not unique."
        )

    logger.info(f"Enriched {len(enriched)} transaction rows")
    return enriched


def write_outputs(
    projects: pd.DataFrame,
    employees: pd.DataFrame,
    transactions: pd.DataFrame,
    raw_row_counts: dict,
    dq_decisions: list,
    start_time: float,
):
    logger.info("Writing outputs...")

    projects.to_csv(os.path.join(OUTPUT_DIR, "projects_clean.csv"), index=False)
    employees.to_csv(os.path.join(OUTPUT_DIR, "employees_clean.csv"), index=False)
    transactions.to_csv(os.path.join(OUTPUT_DIR, "transactions_clean.csv"), index=False)

    elapsed = time.perf_counter() - start_time
    summary_path = os.path.join(OUTPUT_DIR, "pipeline_summary.txt")
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write(f"Pipeline run: {datetime.now().isoformat(timespec='seconds')}\n")
        f.write(f"Execution time: {elapsed:.2f} seconds\n\n")
        f.write("Row counts (before -> after cleaning):\n")
        f.write(f"  projects:     {raw_row_counts['projects']} -> {len(projects)}\n")
        f.write(f"  employees:    {raw_row_counts['employees']} -> {len(employees)}\n")
        f.write(f"  transactions: {raw_row_counts['transactions']} -> {len(transactions)}\n\n")
        f.write("Data quality decisions made:\n")
        for d in dq_decisions:
            f.write(f"  - {d}\n")

    logger.info(f"Wrote outputs to {OUTPUT_DIR}")
    logger.info(f"Pipeline execution time: {elapsed:.2f}s (target: < 30s)")


# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def run_pipeline():
    start_time = time.perf_counter()
    logger.info("=" * 60)
    logger.info("Starting Pillar 2 full ETL pipeline")
    logger.info("=" * 60)

    raw_projects = pillar1_etl.load_projects(os.path.join(DATA_DIR, "projects.csv"))
    raw_employees = pillar1_etl.load_employees(os.path.join(DATA_DIR, "employees.csv"))
    raw_transactions = load_transactions(os.path.join(DATA_DIR, "transactions.json"))

    raw_row_counts = {
        "projects": len(raw_projects),
        "employees": len(raw_employees),
        "transactions": len(raw_transactions),
    }

    clean_projects = pillar1_etl.transform_projects(raw_projects)
    clean_employees = pillar1_etl.clean_employees(raw_employees)
    enriched_txn = enrich_transactions(raw_transactions, clean_projects, clean_employees)

    dq_decisions = [
        "projects: null budget/actual_cost -> 0 (see Pillar 1 etl_pipeline.py)",
        "employees: 6 categories of DQ issues detected & fixed (see Pillar 1 etl_pipeline.py)",
        "transactions: null amount kept as NaN in 'amount' (unknown, not zero); "
        "amount_aed derives a 0.0-filled version for safe aggregation",
        "transactions: null approved_by kept as NaN; is_approved=False derived instead "
        "of fabricating an approver",
    ]

    write_outputs(clean_projects, clean_employees, enriched_txn, raw_row_counts, dq_decisions, start_time)

    elapsed = time.perf_counter() - start_time
    logger.info(f"Pipeline complete in {elapsed:.2f}s.")
    assert elapsed < 30, f"Pipeline exceeded 30s target: {elapsed:.2f}s"


if __name__ == "__main__":
    run_pipeline()
