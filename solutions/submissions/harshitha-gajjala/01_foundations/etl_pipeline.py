"""
Pillar 1 — Foundations
Tasks 1.1 (projects ETL) and 1.3 (employees data quality) for the
StackUp Engineering Academy Data Engineering assessment.

Run: python solutions/submissions/harshitha-gajjala/01_foundations/etl_pipeline.py
Output: outputs/results/harshitha-gajjala/01_foundations/
"""

import os
import logging
import numpy as np
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):  # etl_pipeline.py -> 01_foundations -> harshitha-gajjala -> submissions -> solutions -> repo root
    BASE_DIR = os.path.dirname(BASE_DIR)
DATA_DIR = os.path.join(BASE_DIR, "datasets")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "01_foundations")
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ==============================================================================
# TASK 1.1 — projects.csv
# ==============================================================================

def load_projects(filepath: str) -> pd.DataFrame:
    logger.info("Loading projects data...")
    df = pd.read_csv(filepath)
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce")
    df["end_date"] = pd.to_datetime(df["end_date"], errors="coerce")
    logger.info(f"Loaded {len(df)} project rows")
    return df


def transform_projects(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Transforming projects data...")
    df = df.copy()

    # Null budget/actual_cost -> 0, so downstream arithmetic never breaks on NaN
    null_budget = df["budget"].isna().sum()
    null_cost = df["actual_cost"].isna().sum()
    logger.info(f"Null budget: {null_budget}, null actual_cost: {null_cost} -> filled with 0")
    df["budget"] = df["budget"].fillna(0)
    df["actual_cost"] = df["actual_cost"].fillna(0)

    # Standardise status: strip whitespace, title case
    df["status"] = df["status"].astype(str).str.strip().str.title()

    df["budget_variance"] = df["actual_cost"] - df["budget"]
    df["is_over_budget"] = df["actual_cost"] > df["budget"]

    # duration_days only where both dates present
    df["duration_days"] = (df["end_date"] - df["start_date"]).dt.days

    # budget_utilisation_pct, guarding against div-by-zero
    df["budget_utilisation_pct"] = np.where(
        df["budget"] > 0, df["actual_cost"] / df["budget"] * 100, np.nan
    )

    status_map = {
        "In Progress": "Active",
        "Completed": "Closed",
        "Not Started": "Pending",
        "On Hold": "Pending",
    }
    df["status_category"] = df["status"].map(status_map).fillna("Pending")

    # risk_level: High if Critical priority or over budget; Medium if High priority
    # or >90% utilisation; Low otherwise. Order matters — High wins over Medium.
    is_critical = df["priority"] == "Critical"
    is_high_priority = df["priority"] == "High"
    high_util = df["budget_utilisation_pct"].fillna(0) > 90

    df["risk_level"] = "Low"
    df.loc[is_high_priority | high_util, "risk_level"] = "Medium"
    df.loc[is_critical | df["is_over_budget"], "risk_level"] = "High"

    logger.info(f"Transformed projects: {df.shape[0]} rows x {df.shape[1]} cols")
    return df


# ==============================================================================
# TASK 1.3 — employees.csv data quality
# ==============================================================================

def load_employees(filepath: str) -> pd.DataFrame:
    logger.info("Loading employees data...")
    df = pd.read_csv(filepath, dtype={"hire_date": str})
    logger.info(f"Loaded {len(df)} employee rows")
    null_counts = df.isna().sum()
    logger.info(f"Null counts per column:\n{null_counts[null_counts > 0]}")
    return df


def clean_employees(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning employees data...")
    df = df.copy()

    # Issue 1: Missing values — email is null for some employees.
    missing_email = df["email"].isna() | (df["email"].astype(str).str.strip() == "")
    logger.info(f"Missing emails: {missing_email.sum()}")
    df.loc[missing_email, "email"] = "unknown@presight.ai"

    # Issue 2: Invalid date format — hire_date literal "-999" (garbage sentinel,
    # doesn't match any date shape at all). Year length is intentionally
    # unbounded (\d+) so a shape like "99999-01-01" still counts as "shaped
    # like a date" and falls into the implausible-year check below, instead
    # of being lumped in with pure garbage like "-999".
    valid_shape = df["hire_date"].str.match(r"^\d+-\d{2}-\d{2}$", na=False)
    invalid_format = ~valid_shape
    logger.info(f"Invalid-format hire_date values: {invalid_format.sum()}")

    # Issue 3: Implausible date — hire_date "99999-01-01" matches the y-m-d
    # shape but the year is nonsensical / outside any real business range.
    parsed_year = pd.to_numeric(df["hire_date"].str.extract(r"^(\d+)-\d{2}-\d{2}$")[0], errors="coerce")
    implausible_date = valid_shape & ((parsed_year < 1990) | (parsed_year > 2026))
    logger.info(f"Implausible hire_date values: {implausible_date.sum()}")

    # Both bad-date categories get replaced with NaT, then imputed with the
    # median of all *valid* hire dates so downstream age/tenure math and the
    # Task 1.2 SCD2 valid_from still get a sensible value instead of a null.
    bad_date_mask = invalid_format | implausible_date
    df["hire_date"] = pd.to_datetime(df["hire_date"], format="%Y-%m-%d", errors="coerce")
    median_hire_date = df.loc[~bad_date_mask, "hire_date"].median()
    df.loc[bad_date_mask, "hire_date"] = median_hire_date
    logger.info(f"Total hire_date values imputed with median ({median_hire_date.date()}): {bad_date_mask.sum()}")

    # Issue 4: Numeric out-of-range — years_experience cannot be negative.
    negative_experience = df["years_experience"] < 0
    logger.info(f"Negative years_experience: {negative_experience.sum()}")
    df.loc[negative_experience, "years_experience"] = 0

    # Issue 5: Logical inconsistency — salary doesn't fit the employee's level.
    # Detect via per-level IQR: a Junior earning a Director-level salary is
    # implausible even though the raw number itself isn't out of range.
    def iqr_bounds(s: pd.Series):
        q1, q3 = s.quantile([0.25, 0.75])
        iqr = q3 - q1
        return q1 - 1.5 * iqr, q3 + 1.5 * iqr

    level_bounds = df.groupby("level")["salary"].apply(iqr_bounds)
    lower = df["level"].map(lambda lvl: level_bounds[lvl][0])
    upper = df["level"].map(lambda lvl: level_bounds[lvl][1])
    salary_outlier = (df["salary"] < lower) | (df["salary"] > upper)
    logger.info(f"Salary/level logical inconsistencies: {salary_outlier.sum()}")
    df.loc[salary_outlier, "salary"] = upper[salary_outlier].round().astype(int)

    # Issue 6: Status conflict — an employee listed as their own manager,
    # which contradicts a valid reporting hierarchy.
    self_managed = df["employee_id"] == df["manager_id"]
    logger.info(f"Self-managed (status conflict) rows: {self_managed.sum()}")
    df.loc[self_managed, "manager_id"] = pd.NA

    logger.info(
        "Data quality summary — missing_email=%d, invalid_format_dates=%d, "
        "implausible_dates=%d, negative_experience=%d, salary_level_outliers=%d, "
        "self_managed=%d",
        missing_email.sum(), invalid_format.sum(), implausible_date.sum(),
        negative_experience.sum(), salary_outlier.sum(), self_managed.sum(),
    )
    return df


# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def run_pipeline():
    logger.info("=" * 60)
    logger.info("Starting Pillar 1 ETL pipeline")
    logger.info("=" * 60)

    raw_projects = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    clean_projects = transform_projects(raw_projects)
    projects_out = os.path.join(OUTPUT_DIR, "projects_clean.csv")
    clean_projects.to_csv(projects_out, index=False)
    logger.info(f"Wrote {projects_out} ({clean_projects.shape[0]} rows x {clean_projects.shape[1]} cols)")

    raw_employees = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    clean_emp = clean_employees(raw_employees)
    employees_out = os.path.join(OUTPUT_DIR, "employees_clean.csv")
    clean_emp.to_csv(employees_out, index=False)
    logger.info(f"Wrote {employees_out} ({clean_emp.shape[0]} rows x {clean_emp.shape[1]} cols)")

    logger.info("Pipeline complete.")


if __name__ == "__main__":
    run_pipeline()
