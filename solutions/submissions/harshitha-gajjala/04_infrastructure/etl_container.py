"""
Pillar 4 — Task 4.1: containerised entry point for the Task 2.2 ETL pipeline.

SELF-CONTAINED BY DESIGN (same reasoning as the Pillar 3 Airflow DAG): the
Docker image only bakes in this script + datasets/ + requirements.txt, not
the rest of the solutions/ tree, so this duplicates the Pillar 1/2 cleaning
logic in condensed form rather than reaching across paths that won't exist
inside the container's filesystem.

Paths are read from DATA_DIR / OUTPUT_DIR environment variables, defaulting
to /app/datasets and /app/outputs (this image's WORKDIR layout) so the same
image runs correctly whether those env vars are overridden or not.

Run: python etl_container.py
"""

import os
import time
import json
import logging
from datetime import datetime

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

DATA_DIR = os.environ.get("DATA_DIR", "/app/datasets")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/app/outputs")


# ==============================================================================
# Projects
# ==============================================================================

def load_projects(filepath):
    df = pd.read_csv(filepath)
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce")
    df["end_date"] = pd.to_datetime(df["end_date"], errors="coerce")
    return df


def transform_projects(df):
    df = df.copy()
    null_budget = df["budget"].isna().sum()
    null_cost = df["actual_cost"].isna().sum()
    logger.info(f"Null budget: {null_budget}, null actual_cost: {null_cost} -> filled with 0")
    df["budget"] = df["budget"].fillna(0)
    df["actual_cost"] = df["actual_cost"].fillna(0)
    df["status"] = df["status"].astype(str).str.strip().str.title()
    df["budget_variance"] = df["actual_cost"] - df["budget"]
    df["is_over_budget"] = df["actual_cost"] > df["budget"]
    df["duration_days"] = (df["end_date"] - df["start_date"]).dt.days
    import numpy as np
    df["budget_utilisation_pct"] = np.where(df["budget"] > 0, df["actual_cost"] / df["budget"] * 100, np.nan)
    status_map = {"In Progress": "Active", "Completed": "Closed", "Not Started": "Pending", "On Hold": "Pending"}
    df["status_category"] = df["status"].map(status_map).fillna("Pending")
    is_critical = df["priority"] == "Critical"
    is_high_priority = df["priority"] == "High"
    high_util = df["budget_utilisation_pct"].fillna(0) > 90
    df["risk_level"] = "Low"
    df.loc[is_high_priority | high_util, "risk_level"] = "Medium"
    df.loc[is_critical | df["is_over_budget"], "risk_level"] = "High"
    return df


# ==============================================================================
# Employees
# ==============================================================================

def load_employees(filepath):
    return pd.read_csv(filepath, dtype={"hire_date": str})


def clean_employees(df):
    df = df.copy()
    missing_email = df["email"].isna() | (df["email"].astype(str).str.strip() == "")
    logger.info(f"Missing emails: {missing_email.sum()}")
    df.loc[missing_email, "email"] = "unknown@presight.ai"

    valid_shape = df["hire_date"].str.match(r"^\d+-\d{2}-\d{2}$", na=False)
    invalid_format = ~valid_shape
    parsed_year = pd.to_numeric(df["hire_date"].str.extract(r"^(\d+)-\d{2}-\d{2}$")[0], errors="coerce")
    implausible_date = valid_shape & ((parsed_year < 1990) | (parsed_year > 2026))
    bad_date_mask = invalid_format | implausible_date
    df["hire_date"] = pd.to_datetime(df["hire_date"], format="%Y-%m-%d", errors="coerce")
    median_hire_date = df.loc[~bad_date_mask, "hire_date"].median()
    df.loc[bad_date_mask, "hire_date"] = median_hire_date
    logger.info(f"Bad hire_date values imputed with median ({median_hire_date.date()}): {bad_date_mask.sum()}")

    negative_experience = df["years_experience"] < 0
    logger.info(f"Negative years_experience: {negative_experience.sum()}")
    df.loc[negative_experience, "years_experience"] = 0

    def iqr_bounds(s):
        q1, q3 = s.quantile([0.25, 0.75])
        iqr = q3 - q1
        return q1 - 1.5 * iqr, q3 + 1.5 * iqr

    level_bounds = df.groupby("level")["salary"].apply(iqr_bounds)
    lower = df["level"].map(lambda lvl: level_bounds[lvl][0])
    upper = df["level"].map(lambda lvl: level_bounds[lvl][1])
    salary_outlier = (df["salary"] < lower) | (df["salary"] > upper)
    logger.info(f"Salary/level logical inconsistencies: {salary_outlier.sum()}")
    df.loc[salary_outlier, "salary"] = upper[salary_outlier].round().astype(int)

    self_managed = df["employee_id"] == df["manager_id"]
    logger.info(f"Self-managed (status conflict) rows: {self_managed.sum()}")
    df.loc[self_managed, "manager_id"] = pd.NA

    return df


# ==============================================================================
# Transactions
# ==============================================================================

def load_transactions(filepath):
    with open(filepath, encoding="utf-8") as f:
        records = json.load(f)
    df = pd.DataFrame.from_records(records)
    df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")
    return df


def enrich_transactions(transactions, projects, employees):
    enriched = transactions.merge(
        projects[["project_id", "project_name", "department"]], on="project_id", how="left"
    )
    enriched = enriched.merge(
        employees[["employee_id", "full_name"]].rename(
            columns={"employee_id": "approved_by", "full_name": "approver_full_name"}
        ),
        on="approved_by", how="left",
    )
    enriched["is_approved"] = enriched["approved_by"].notna()
    enriched["amount_aed"] = pd.to_numeric(enriched["amount"], errors="coerce").fillna(0.0)
    enriched["transaction_year_month"] = enriched["transaction_date"].dt.strftime("%Y-%m")

    if len(enriched) != len(transactions):
        raise AssertionError("Row count changed during enrichment — a join key is not unique.")
    return enriched


def write_outputs(projects, employees, transactions, raw_row_counts, start_time):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    projects.to_csv(os.path.join(OUTPUT_DIR, "projects_clean.csv"), index=False)
    employees.to_csv(os.path.join(OUTPUT_DIR, "employees_clean.csv"), index=False)
    transactions.to_csv(os.path.join(OUTPUT_DIR, "transactions_clean.csv"), index=False)

    elapsed = time.perf_counter() - start_time
    with open(os.path.join(OUTPUT_DIR, "pipeline_summary.txt"), "w", encoding="utf-8") as f:
        f.write(f"Pipeline run: {datetime.now().isoformat(timespec='seconds')}\n")
        f.write(f"Execution time: {elapsed:.2f} seconds\n\n")
        f.write("Row counts (before -> after cleaning):\n")
        f.write(f"  projects:     {raw_row_counts['projects']} -> {len(projects)}\n")
        f.write(f"  employees:    {raw_row_counts['employees']} -> {len(employees)}\n")
        f.write(f"  transactions: {raw_row_counts['transactions']} -> {len(transactions)}\n")

    logger.info(f"Wrote outputs to {OUTPUT_DIR} in {elapsed:.2f}s")


# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def run_pipeline():
    start_time = time.perf_counter()
    logger.info("=" * 60)
    logger.info(f"Starting containerised ETL pipeline (DATA_DIR={DATA_DIR}, OUTPUT_DIR={OUTPUT_DIR})")
    logger.info("=" * 60)

    raw_projects = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    raw_employees = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    raw_transactions = load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    raw_row_counts = {"projects": len(raw_projects), "employees": len(raw_employees), "transactions": len(raw_transactions)}

    clean_projects = transform_projects(raw_projects)
    clean_employees_df = clean_employees(raw_employees)
    enriched_txn = enrich_transactions(raw_transactions, clean_projects, clean_employees_df)

    write_outputs(clean_projects, clean_employees_df, enriched_txn, raw_row_counts, start_time)

    elapsed = time.perf_counter() - start_time
    logger.info(f"Pipeline complete in {elapsed:.2f}s (target: < 30s for 50K transactions).")


if __name__ == "__main__":
    run_pipeline()
