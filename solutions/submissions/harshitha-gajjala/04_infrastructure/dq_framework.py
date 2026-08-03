"""
Pillar 4 — Task 4.3: Configurable Data Quality Framework.

Every rule and threshold lives in DQ_CONFIG below. Extending coverage to a
new dataset or column means editing this dict — the check functions never
need to change. Thresholds here are set from the REAL observed distributions
in this repo's datasets (see comments), not guessed round numbers.

Run: python dq_framework.py
Output: outputs/dq_report_{dataset}.md per dataset
"""

import os
import json
import logging

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):  # dq_framework.py -> 04_infrastructure -> harshitha-gajjala -> submissions -> solutions -> repo root
    BASE_DIR = os.path.dirname(BASE_DIR)

DATA_DIR = os.path.join(BASE_DIR, "datasets")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "04_infrastructure")


# ==============================================================================
# CONFIG — rules & thresholds (edit this, not the check functions, to extend)
# ==============================================================================

DQ_CONFIG = {
    "projects": {
        "completeness_threshold": 0.90,
        "pk_columns": ["project_id"],
        # budget observed range 50,000-2,000,000; actual_cost up to 2,381,747
        # (over-budget projects legitimately exceed budget) — max set with headroom.
        "numeric_ranges": {
            "budget": {"min": 0, "max": 3_000_000},
            "actual_cost": {"min": 0, "max": 3_000_000},
        },
        "date_columns": {"start_date": {"allow_future": True}, "end_date": {"allow_future": True}},
        "consistency_rules": [
            {"type": "before", "columns": ["start_date", "end_date"]},
            {"type": "non_negative", "column": "actual_cost"},
        ],
        "foreign_keys": {"project_manager_id": ("employees", "employee_id")},
        "distribution_check_columns": ["department", "status", "region"],
    },
    "employees": {
        "completeness_threshold": 0.85,
        "pk_columns": ["employee_id"],
        "numeric_ranges": {
            "salary": {"min": 10_000, "max": 80_000},
            "years_experience": {"min": 0, "max": 50},
        },
        "date_columns": {"hire_date": {"allow_future": False}},
        "consistency_rules": [
            # "salary level matches role level" — bounds derived from the REAL
            # per-level salary quartiles (e.g. Junior 25%-75% = 12,990-15,571,
            # Director = 58,217-63,498), padded for legitimate variance.
            {
                "type": "bounds_by_category",
                "category_column": "level",
                "value_column": "salary",
                "bounds": {
                    "Junior": (10_000, 20_000),
                    "Mid": (15_000, 26_000),
                    "Senior": (23_000, 38_000),
                    "Lead": (36_000, 52_000),
                    "Director": (48_000, 70_000),
                },
            },
        ],
        "foreign_keys": {"manager_id": ("employees", "employee_id")},  # self-referential
        # EMP0000 is a deliberate sentinel meaning "no manager" (top of the org
        # hierarchy) — verified it never appears as a real employee_id row, so
        # it's excluded here rather than reported as 5 orphaned FK values every run.
        "foreign_key_exceptions": {"manager_id": ["EMP0000"]},
        "distribution_check_columns": ["department", "level", "region", "status"],
        "outlier_columns": ["salary", "years_experience"],
    },
    "transactions": {
        # transactions has documented, expected nulls in amount/approved_by
        # (see Pillar 2 Task 2.2 null-handling decisions) — threshold set
        # accordingly rather than at the 90% used for cleaner datasets.
        "completeness_threshold": 0.80,
        "pk_columns": ["transaction_id"],
        "numeric_ranges": {"amount": {"min": 0, "max": 850_000}},  # observed max 799,325
        "date_columns": {"transaction_date": {"allow_future": False}},
        "consistency_rules": [
            {"type": "non_negative", "column": "amount"},
        ],
        "foreign_keys": {
            "project_id": ("projects", "project_id"),
            "approved_by": ("employees", "employee_id"),
        },
        "freshness_column": "transaction_date",
        "freshness_max_age_days": 30,
        # "currency" deliberately excluded: this system only ever transacts in
        # AED, so it's a legitimately constant column — the 30% skew check
        # would flag it as "100% one value" on every single run with zero
        # diagnostic value, unlike category/payment_status which have real spread.
        "distribution_check_columns": ["category", "payment_status"],
        "outlier_columns": ["amount"],
    },
}


# ==============================================================================
# Individual checks — each takes (df, config[, reference_frames]) and returns
# {"status": "PASS"/"FAIL", "details": ..., ...}
# ==============================================================================

def check_completeness(df: pd.DataFrame, config: dict) -> dict:
    threshold = config["completeness_threshold"]
    details = {col: round(1 - df[col].isna().mean(), 4) for col in df.columns}
    failed = [c for c, v in details.items() if v < threshold]
    return {"status": "FAIL" if failed else "PASS", "details": details, "failed_columns": failed}


def check_uniqueness(df: pd.DataFrame, config: dict) -> dict:
    parts, failed = [], False
    for pk in config.get("pk_columns", []):
        total, unique = len(df), df[pk].nunique()
        parts.append(f"{pk}: {unique} unique / {total} total")
        if unique != total:
            failed = True
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


def check_validity_numeric(df: pd.DataFrame, config: dict) -> dict:
    parts, failed = [], False
    for col, bounds in config.get("numeric_ranges", {}).items():
        below = int((df[col] < bounds["min"]).sum())
        above = int((df[col] > bounds["max"]).sum())
        if below or above:
            failed = True
        parts.append(f"{col}: {below} value(s) below minimum ({bounds['min']}), {above} value(s) above maximum ({bounds['max']})")
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


def check_validity_date(df: pd.DataFrame, config: dict) -> dict:
    parts, failed = [], False
    now = pd.Timestamp.now()
    for col, opts in config.get("date_columns", {}).items():
        originally_null = df[col].isna()
        parsed = pd.to_datetime(df[col], errors="coerce")
        unparseable = int((parsed.isna() & ~originally_null).sum())
        future_count = 0
        if not opts.get("allow_future", True):
            future_count = int((parsed > now).sum())
        if unparseable or future_count:
            failed = True
        msg = f"{col}: {unparseable} unparseable value(s)"
        if not opts.get("allow_future", True):
            msg += f", {future_count} future-dated value(s) (not allowed)"
        parts.append(msg)
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


def check_consistency(df: pd.DataFrame, config: dict) -> dict:
    parts, failed = [], False
    for rule in config.get("consistency_rules", []):
        rtype = rule["type"]
        if rtype == "before":
            c1, c2 = rule["columns"]
            d1, d2 = pd.to_datetime(df[c1], errors="coerce"), pd.to_datetime(df[c2], errors="coerce")
            violations = int((d1.notna() & d2.notna() & (d1 >= d2)).sum())
            parts.append(f"{c1} < {c2}: {violations} violation(s)")
            failed |= violations > 0
        elif rtype == "non_negative":
            col = rule["column"]
            violations = int((df[col] < 0).sum())
            parts.append(f"{col} >= 0: {violations} violation(s)")
            failed |= violations > 0
        elif rtype == "bounds_by_category":
            cat_col, val_col, bounds = rule["category_column"], rule["value_column"], rule["bounds"]
            lower = df[cat_col].map(lambda c: bounds[c][0] if c in bounds else None)
            upper = df[cat_col].map(lambda c: bounds[c][1] if c in bounds else None)
            has_bounds = lower.notna()
            violations = int((has_bounds & ((df[val_col] < lower) | (df[val_col] > upper))).sum())
            parts.append(f"{val_col} within {cat_col}-specific bounds: {violations} violation(s)")
            failed |= violations > 0
        else:
            raise ValueError(f"Unknown consistency rule type: {rtype}")
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


def check_referential_integrity(df: pd.DataFrame, config: dict, reference_frames: dict) -> dict:
    parts, failed = [], False
    exceptions = config.get("foreign_key_exceptions", {})
    for col, (ref_dataset, ref_col) in config.get("foreign_keys", {}).items():
        ref_df = reference_frames.get(ref_dataset)
        if ref_df is None:
            parts.append(f"{col} -> {ref_dataset}.{ref_col}: reference dataset not supplied, skipped")
            continue
        valid_values = set(ref_df[ref_col].dropna())
        candidates = df[col].dropna()
        candidates = candidates[~candidates.isin(exceptions.get(col, []))]
        orphans = int((~candidates.isin(valid_values)).sum())
        parts.append(f"{col} -> {ref_dataset}.{ref_col}: {orphans} orphaned value(s)")
        failed |= orphans > 0
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


# ---- Bonus checks ----

def check_distribution(df: pd.DataFrame, config: dict) -> dict:
    parts, failed = [], False
    for col in config.get("distribution_check_columns", []):
        if col not in df.columns or len(df) == 0:
            continue
        top_share = df[col].value_counts(normalize=True, dropna=True).max()
        parts.append(f"{col}: top value share = {top_share:.1%}")
        failed |= top_share > 0.30
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


def check_freshness(df: pd.DataFrame, config: dict):
    col = config.get("freshness_column")
    max_age = config.get("freshness_max_age_days")
    if not col:
        return None
    parsed = pd.to_datetime(df[col], errors="coerce").dropna()
    if parsed.empty:
        return {"status": "FAIL", "details": f"{col}: no parseable dates"}
    max_date = parsed.max()
    age_days = (pd.Timestamp.now() - max_date).days
    status = "FAIL" if age_days > max_age else "PASS"
    return {"status": status, "details": f"Most recent {col}: {max_date.date()} ({age_days} days old, threshold {max_age})"}


def check_outliers(df: pd.DataFrame, config: dict):
    cols = config.get("outlier_columns", [])
    if not cols:
        return None
    parts, failed = [], False
    for col in cols:
        s = df[col].dropna()
        mean, std = s.mean(), s.std()
        outliers = int(((s - mean).abs() > 3 * std).sum())
        parts.append(f"{col}: {outliers} value(s) > 3 std dev from mean (mean={mean:.1f}, std={std:.1f})")
        failed |= outliers > 0
    return {"status": "FAIL" if failed else "PASS", "details": "; ".join(parts)}


# ==============================================================================
# Orchestrator
# ==============================================================================

def run_data_quality_checks(df: pd.DataFrame, dataset_name: str, reference_frames: dict = None) -> dict:
    config = DQ_CONFIG[dataset_name]
    reference_frames = reference_frames or {}

    results = {
        "completeness": check_completeness(df, config),
        "uniqueness": check_uniqueness(df, config),
        "validity_numeric": check_validity_numeric(df, config),
        "validity_date": check_validity_date(df, config),
        "consistency": check_consistency(df, config),
        "referential_integrity": check_referential_integrity(df, config, reference_frames),
    }
    for name, fn in (("distribution", check_distribution), ("freshness", check_freshness), ("outliers", check_outliers)):
        result = fn(df, config)
        if result is not None:
            results[name] = result

    for name, r in results.items():
        if r["status"] == "FAIL":
            logger.warning(f"[{dataset_name}] DQ check FAILED: {name} -> {r['details']}")

    checks_run = len(results)
    checks_passed = sum(1 for r in results.values() if r["status"] == "PASS")

    return {
        "dataset_name": dataset_name,
        "checks_run": checks_run,
        "checks_passed": checks_passed,
        "checks_failed": checks_run - checks_passed,
        "results": results,
    }


def write_markdown_report(dq_result: dict, output_dir: str) -> str:
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, f"dq_report_{dq_result['dataset_name']}.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"# Data Quality Report — {dq_result['dataset_name']}\n\n")
        f.write(f"**Checks run:** {dq_result['checks_run']} | "
                f"**Passed:** {dq_result['checks_passed']} | "
                f"**Failed:** {dq_result['checks_failed']}\n\n")
        for name, r in dq_result["results"].items():
            f.write(f"## {name.replace('_', ' ').title()} — {r['status']}\n\n")
            details = r["details"]
            if isinstance(details, dict):
                f.write("| Column | Completeness |\n|---|---|\n")
                for k, v in details.items():
                    f.write(f"| {k} | {v:.1%} |\n")
                f.write("\n")
                if r.get("failed_columns"):
                    f.write(f"**Failed columns (below threshold):** {', '.join(r['failed_columns'])}\n\n")
            else:
                f.write(f"{details}\n\n")
    logger.info(f"Wrote {path}")
    return path


# ==============================================================================
# ENTRY POINT — run against the real datasets (raw, pre-cleaning) so the
# framework's actual failure-detection is demonstrated honestly, not just
# a trivial all-PASS run against already-cleaned data.
# ==============================================================================

def run_all():
    projects = pd.read_csv(os.path.join(DATA_DIR, "projects.csv"))
    employees = pd.read_csv(os.path.join(DATA_DIR, "employees.csv"), dtype={"hire_date": str})
    with open(os.path.join(DATA_DIR, "transactions.json"), encoding="utf-8") as f:
        transactions = pd.DataFrame(json.load(f))

    reference_frames = {"projects": projects, "employees": employees}

    all_results = {}
    for name, df in (("projects", projects), ("employees", employees), ("transactions", transactions)):
        result = run_data_quality_checks(df, name, reference_frames=reference_frames)
        all_results[name] = result
        write_markdown_report(result, OUTPUT_DIR)
        logger.info(
            f"{name}: {result['checks_passed']}/{result['checks_run']} checks passed"
        )

    return all_results


if __name__ == "__main__":
    run_all()
