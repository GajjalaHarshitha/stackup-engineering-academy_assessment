"""
Standalone proof that the Airflow DAG's DQ gate (task_validate_data_quality
in airflow_dag.py) actually BLOCKS on bad data, not just passes on good data.

Runs the same run_data_quality_checks() logic against a deliberately
corrupted projects DataFrame (60% nulls in a key column, i.e. below the 80%
completeness threshold) and confirms a ValueError is raised.

Run: python test_dq_gate.py
"""
import sys
import os
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from airflow_dag import run_data_quality_checks, COMPLETENESS_THRESHOLD

# Good data — completeness gate should PASS
good = pd.DataFrame({
    "project_id": [f"PRJ{i:04d}" for i in range(100)],
    "project_name": [f"Project {i}" for i in range(100)],
    "status": ["Active"] * 100,
    "budget": [10000] * 100,
    "actual_cost": [9000] * 100,
})
result_good = run_data_quality_checks(good, "projects")
assert result_good["passed"], f"Expected good data to pass, got: {result_good}"
print("PASS: clean data correctly passes the DQ gate ->", result_good["completeness"])

# Bad data — 60% of actual_cost is null, well below the 80% threshold
bad = good.copy()
bad.loc[:59, "actual_cost"] = None
result_bad = run_data_quality_checks(bad, "projects")
assert not result_bad["passed"], f"Expected bad data to fail, got: {result_bad}"
assert "actual_cost" in result_bad["failed_columns"]
print("PASS: corrupted data correctly FAILS the DQ gate ->", result_bad["failed_columns"])

# Confirm the actual gate task function raises ValueError (the real blocking mechanism)
from airflow_dag import task_validate_data_quality
import unittest.mock as mock

with mock.patch("airflow_dag.load_projects", return_value=bad), \
     mock.patch("airflow_dag.load_employees", return_value=good.rename(columns={"project_id": "employee_id"})), \
     mock.patch("airflow_dag.load_transactions", return_value=pd.DataFrame({
         "transaction_id": ["T1"], "project_id": ["PRJ0001"], "amount": [100],
     })):
    fake_ti = mock.MagicMock()
    try:
        task_validate_data_quality(ti=fake_ti, execution_date=None)
        raise SystemExit("FAIL: task_validate_data_quality did not raise on bad data!")
    except ValueError as e:
        print(f"PASS: task_validate_data_quality raised ValueError as expected -> {e}")

print("\nAll DQ gate blocking-behaviour checks passed.")
