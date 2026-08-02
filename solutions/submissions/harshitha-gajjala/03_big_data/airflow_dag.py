"""
Pillar 3 — Task 3.3: Airflow DAG orchestrating the Pillar 1/2 ETL pipeline.

SELF-CONTAINED BY NECESSITY: docker-compose.yml only mounts ./starter_files
-> /opt/airflow/dags, ./datasets -> /opt/airflow/datasets, and
./outputs -> /opt/airflow/outputs into the Airflow containers — not
solutions/. So this file cannot import the Pillar 1/2 solution modules; it
duplicates the same load/transform/clean/enrich logic in a condensed form
so the DAG runs correctly against the mounted container paths.

DEPLOY (matches this repo's documented workflow):
  docker cp solutions/submissions/harshitha-gajjala/03_big_data/airflow_dag.py \
      presight-airflow-scheduler:/opt/airflow/dags/presight_etl_pipeline.py
  docker cp solutions/submissions/harshitha-gajjala/03_big_data/airflow_dag.py \
      presight-airflow-webserver:/opt/airflow/dags/presight_etl_pipeline.py
  docker compose restart airflow-scheduler airflow-webserver
  # UI: http://localhost:8081 (admin/admin)
"""

import os
import json
import logging
from datetime import timedelta

import pandas as pd
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)

DATA_DIR = "/opt/airflow/datasets"
OUTPUT_DIR = "/opt/airflow/outputs/results/harshitha-gajjala/03_big_data/airflow"

# Key columns whose completeness is checked by the DQ gate.
KEY_COLUMNS = {
    "projects": ["project_id", "project_name", "status", "budget", "actual_cost"],
    "employees": ["employee_id", "email", "salary", "hire_date"],
    "transactions": ["transaction_id", "project_id", "amount"],
}
COMPLETENESS_THRESHOLD = 0.80


# ==============================================================================
# ETL functions (condensed from Pillar 1/2 — see those solutions for the
# fully-documented versions; behaviour here is intentionally identical)
# ==============================================================================

def load_projects(filepath):
    df = pd.read_csv(filepath)
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce")
    df["end_date"] = pd.to_datetime(df["end_date"], errors="coerce")
    return df


def transform_projects(df):
    df = df.copy()
    df["budget"] = df["budget"].fillna(0)
    df["actual_cost"] = df["actual_cost"].fillna(0)
    df["status"] = df["status"].astype(str).str.strip().str.title()
    df["budget_variance"] = df["actual_cost"] - df["budget"]
    df["is_over_budget"] = df["actual_cost"] > df["budget"]
    df["duration_days"] = (df["end_date"] - df["start_date"]).dt.days
    df["budget_utilisation_pct"] = (df["actual_cost"] / df["budget"].replace(0, pd.NA)) * 100
    status_map = {"In Progress": "Active", "Completed": "Closed", "Not Started": "Pending", "On Hold": "Pending"}
    df["status_category"] = df["status"].map(status_map).fillna("Pending")
    is_critical = df["priority"] == "Critical"
    is_high_priority = df["priority"] == "High"
    high_util = df["budget_utilisation_pct"].fillna(0) > 90
    df["risk_level"] = "Low"
    df.loc[is_high_priority | high_util, "risk_level"] = "Medium"
    df.loc[is_critical | df["is_over_budget"], "risk_level"] = "High"
    return df


def load_employees(filepath):
    return pd.read_csv(filepath, dtype={"hire_date": str})


def clean_employees(df):
    df = df.copy()
    df.loc[df["email"].isna(), "email"] = "unknown@presight.ai"

    valid_shape = df["hire_date"].str.match(r"^\d+-\d{2}-\d{2}$", na=False)
    parsed_year = pd.to_numeric(df["hire_date"].str.extract(r"^(\d+)-\d{2}-\d{2}$")[0], errors="coerce")
    implausible = valid_shape & ((parsed_year < 1990) | (parsed_year > 2026))
    bad_date = (~valid_shape) | implausible
    df["hire_date"] = pd.to_datetime(df["hire_date"], format="%Y-%m-%d", errors="coerce")
    median_hire_date = df.loc[~bad_date, "hire_date"].median()
    df.loc[bad_date, "hire_date"] = median_hire_date

    df.loc[df["years_experience"] < 0, "years_experience"] = 0

    def iqr_bounds(s):
        q1, q3 = s.quantile([0.25, 0.75])
        iqr = q3 - q1
        return q1 - 1.5 * iqr, q3 + 1.5 * iqr

    level_bounds = df.groupby("level")["salary"].apply(iqr_bounds)
    upper = df["level"].map(lambda lvl: level_bounds[lvl][1])
    salary_outlier = df["salary"] > upper
    df.loc[salary_outlier, "salary"] = upper[salary_outlier].round().astype(int)

    df.loc[df["employee_id"] == df["manager_id"], "manager_id"] = pd.NA
    return df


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
    return enriched


def run_data_quality_checks(df: pd.DataFrame, dataset_name: str) -> dict:
    """
    Completeness (% non-null) per key column, plus a uniqueness check on the
    first key column (treated as the natural primary key).
    """
    key_cols = KEY_COLUMNS[dataset_name]
    completeness = {col: round(1 - df[col].isna().mean(), 4) for col in key_cols if col in df.columns}
    pk_col = key_cols[0]
    uniqueness = round(df[pk_col].nunique() / len(df), 4) if len(df) else 0.0

    failures = {col: pct for col, pct in completeness.items() if pct < COMPLETENESS_THRESHOLD}

    return {
        "dataset": dataset_name,
        "row_count": len(df),
        "completeness": completeness,
        "primary_key_uniqueness": {pk_col: uniqueness},
        "failed_columns": failures,
        "passed": len(failures) == 0,
    }


def write_outputs(projects, employees, transactions):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    paths = {
        "projects": os.path.join(OUTPUT_DIR, "projects_clean.csv"),
        "employees": os.path.join(OUTPUT_DIR, "employees_clean.csv"),
        "transactions": os.path.join(OUTPUT_DIR, "transactions_clean.csv"),
    }
    projects.to_csv(paths["projects"], index=False)
    employees.to_csv(paths["employees"], index=False)
    transactions.to_csv(paths["transactions"], index=False)
    return paths


# ==============================================================================
# TASK 3.3b — Task functions
# ==============================================================================

def task_extract_projects(**context):
    ti = context["ti"]
    df = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    ti.xcom_push(key="projects_raw_count", value=len(df))
    logger.info(f"Extracted {len(df)} project rows")


def task_extract_employees(**context):
    ti = context["ti"]
    df = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    ti.xcom_push(key="employees_raw_count", value=len(df))
    logger.info(f"Extracted {len(df)} employee rows")


def task_extract_transactions(**context):
    ti = context["ti"]
    df = load_transactions(os.path.join(DATA_DIR, "transactions.json"))
    ti.xcom_push(key="transactions_raw_count", value=len(df))
    logger.info(f"Extracted {len(df)} transaction rows")


def task_validate_data_quality(**context):
    """DQ GATE — raises ValueError (blocking all downstream tasks) if any
    key column's completeness drops below 80% in any of the 3 datasets."""
    ti = context["ti"]

    projects = load_projects(os.path.join(DATA_DIR, "projects.csv"))
    employees = load_employees(os.path.join(DATA_DIR, "employees.csv"))
    transactions = load_transactions(os.path.join(DATA_DIR, "transactions.json"))

    results = {
        "projects": run_data_quality_checks(projects, "projects"),
        "employees": run_data_quality_checks(employees, "employees"),
        "transactions": run_data_quality_checks(transactions, "transactions"),
    }
    ti.xcom_push(key="dq_results", value=results)

    all_failures = {name: r["failed_columns"] for name, r in results.items() if not r["passed"]}
    if all_failures:
        raise ValueError(
            f"Data quality gate failed — completeness below {COMPLETENESS_THRESHOLD:.0%} "
            f"on: {all_failures}. Downstream tasks will not run."
        )
    logger.info(f"DQ gate passed: {results}")


def task_transform_and_enrich(**context):
    ti = context["ti"]
    projects = transform_projects(load_projects(os.path.join(DATA_DIR, "projects.csv")))
    employees = clean_employees(load_employees(os.path.join(DATA_DIR, "employees.csv")))
    transactions = enrich_transactions(
        load_transactions(os.path.join(DATA_DIR, "transactions.json")), projects, employees
    )
    ti.xcom_push(key="projects_clean_count", value=len(projects))
    ti.xcom_push(key="employees_clean_count", value=len(employees))
    ti.xcom_push(key="transactions_clean_count", value=len(transactions))
    # Re-derive in load_to_output rather than serialize whole DataFrames through XCom
    # (XCom is for small metadata, not multi-thousand-row DataFrames).


def task_load_to_output(**context):
    projects = transform_projects(load_projects(os.path.join(DATA_DIR, "projects.csv")))
    employees = clean_employees(load_employees(os.path.join(DATA_DIR, "employees.csv")))
    transactions = enrich_transactions(
        load_transactions(os.path.join(DATA_DIR, "transactions.json")), projects, employees
    )
    paths = write_outputs(projects, employees, transactions)
    context["ti"].xcom_push(key="output_paths", value=paths)
    logger.info(f"Wrote outputs: {paths}")


def task_generate_pipeline_report(**context):
    ti = context["ti"]
    execution_date = context["execution_date"]

    raw_counts = {
        "projects": ti.xcom_pull(task_ids="extract_projects", key="projects_raw_count"),
        "employees": ti.xcom_pull(task_ids="extract_employees", key="employees_raw_count"),
        "transactions": ti.xcom_pull(task_ids="extract_transactions", key="transactions_raw_count"),
    }
    clean_counts = {
        "projects": ti.xcom_pull(task_ids="transform_and_enrich", key="projects_clean_count"),
        "employees": ti.xcom_pull(task_ids="transform_and_enrich", key="employees_clean_count"),
        "transactions": ti.xcom_pull(task_ids="transform_and_enrich", key="transactions_clean_count"),
    }
    dq_results = ti.xcom_pull(task_ids="validate_data_quality", key="dq_results")
    output_paths = ti.xcom_pull(task_ids="load_to_output", key="output_paths")

    os.makedirs(os.path.join("/opt/airflow/outputs"), exist_ok=True)
    report_path = f"/opt/airflow/outputs/pipeline_report_{execution_date.date()}.txt"
    with open(report_path, "w", encoding="utf-8") as f:
        f.write(f"Presight ETL Pipeline Report — {execution_date.isoformat()}\n")
        f.write("=" * 60 + "\n\n")
        f.write("Row counts (raw -> clean):\n")
        for name in raw_counts:
            f.write(f"  {name:15s}: {raw_counts[name]} -> {clean_counts[name]}\n")
        f.write("\nData quality gate results:\n")
        f.write(json.dumps(dq_results, indent=2) + "\n")
        f.write("\nFiles written:\n")
        for name, path in (output_paths or {}).items():
            f.write(f"  {name}: {path}\n")

    logger.info(f"Pipeline report written to {report_path}")


# ==============================================================================
# TASK 3.3a — DAG definition
# ==============================================================================

default_args = {
    "owner": "harshitha-gajjala",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="presight_etl_pipeline",
    default_args=default_args,
    description="Daily ETL pipeline for Presight project management data",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Dubai"),
    schedule_interval="0 6 * * *",  # 06:00 daily, interpreted in the DAG's Asia/Dubai timezone (UTC+4, no DST)
    catchup=False,
    max_active_runs=1,
    tags=["presight", "etl", "assessment"],
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    extract_projects = PythonOperator(task_id="extract_projects", python_callable=task_extract_projects)
    extract_employees = PythonOperator(task_id="extract_employees", python_callable=task_extract_employees)
    extract_transactions = PythonOperator(task_id="extract_transactions", python_callable=task_extract_transactions)

    validate_dq = PythonOperator(task_id="validate_data_quality", python_callable=task_validate_data_quality)
    transform_enrich = PythonOperator(task_id="transform_and_enrich", python_callable=task_transform_and_enrich)
    load_output = PythonOperator(task_id="load_to_output", python_callable=task_load_to_output)
    pipeline_report = PythonOperator(task_id="generate_pipeline_report", python_callable=task_generate_pipeline_report)

    start >> [extract_projects, extract_employees, extract_transactions] >> validate_dq
    validate_dq >> transform_enrich >> load_output >> pipeline_report >> end
