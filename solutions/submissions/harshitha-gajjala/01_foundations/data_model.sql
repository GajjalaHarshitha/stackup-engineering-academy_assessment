-- ============================================================================
-- Pillar 1 — Task 1.2: Star Schema with SCD Type 2 (dim_employee)
-- Engine: DuckDB
--
-- Run from the repo root, e.g.:
--   duckdb warehouse.duckdb < solutions/submissions/harshitha-gajjala/01_foundations/data_model.sql
--
-- Sources:
--   outputs/results/harshitha-gajjala/01_foundations/projects_clean.csv   (Task 1.1 output)
--   outputs/results/harshitha-gajjala/01_foundations/employees_clean.csv (Task 1.3 output, current state)
--   datasets/employees_salary_history.csv                                (historical changes)
--   datasets/transactions.json                                          (fact source, vendor source)
-- ============================================================================


-- ============================================================================
-- SECTION 1 — Star schema DDL / build
-- ============================================================================

-- ---------------------------------------------------------------------------
-- dim_date
-- Design: standard full calendar dimension, one row per day. Built as a
-- generated range rather than derived from source dates so every fact/dim
-- date (including ones not yet present in the data) resolves to a row.
-- date_key is the conventional YYYYMMDD integer surrogate, which also makes
-- it independently meaningful (sortable, human-readable) without a join.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_date AS
SELECT
    CAST(strftime(d, '%Y%m%d') AS INTEGER)                    AS date_key,
    d                                                          AS full_date,
    EXTRACT(year FROM d)                                       AS year,
    EXTRACT(quarter FROM d)                                    AS quarter,
    EXTRACT(month FROM d)                                      AS month,
    strftime(d, '%B')                                          AS month_name,
    EXTRACT(week FROM d)                                       AS week,
    EXTRACT(day FROM d)                                        AS day,
    dayofweek(d)                                                AS day_of_week,   -- 0 = Sunday .. 6 = Saturday
    dayofweek(d) IN (0, 6)                                      AS is_weekend
FROM (
    SELECT unnest(generate_series(DATE '2000-01-01', DATE '2030-12-31', INTERVAL 1 DAY)) AS d
);


-- ---------------------------------------------------------------------------
-- dim_project
-- Design: one row per project_id from the Task 1.1 cleaned output — status,
-- budget and derived risk/utilisation fields are already resolved there, so
-- this dimension is a thin surrogate-keyed wrapper rather than re-deriving
-- logic that belongs to the ETL layer.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_project AS
SELECT
    ROW_NUMBER() OVER (ORDER BY project_id)  AS project_key,
    project_id,
    project_name,
    department,
    status,
    status_category,
    priority,
    risk_level,
    region,
    project_manager_id,
    budget,
    actual_cost,
    budget_utilisation_pct,
    start_date,
    end_date
FROM read_csv_auto('outputs/results/harshitha-gajjala/01_foundations/projects_clean.csv');


-- ---------------------------------------------------------------------------
-- dim_vendor
-- Design: vendor_id/vendor_name only exist embedded in transactions.json, so
-- this dimension is derived by de-duplicating on the natural key. Verified
-- 1:1 (every vendor_id maps to exactly one vendor_name) before assuming this
-- simple GROUP BY is safe.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE dim_vendor AS
SELECT
    ROW_NUMBER() OVER (ORDER BY vendor_id)  AS vendor_key,
    vendor_id,
    ANY_VALUE(vendor_name)                  AS vendor_name
FROM read_json_auto('datasets/transactions.json')
GROUP BY vendor_id;


-- ---------------------------------------------------------------------------
-- dim_employee  (SCD Type 2)
-- Design:
--   * employees_clean.csv only tracks salary/role/level for the ~594 employees
--     that appear in employees_salary_history.csv. All other attributes
--     (name, email, department, region, manager_id, hire_date, status) are
--     NOT tracked historically in the source data, so every historical
--     version of an employee carries forward that employee's CURRENT value
--     for those columns — only salary/role/level truly vary by period. This
--     is called out explicitly since it's the key modelling assumption.
--   * For employees with history: one row per history record (using that
--     record's new_salary/new_role/new_level as the value "as of"
--     effective_date) plus valid_to computed as the next record's
--     effective_date minus one day, via LEAD(). The final version is
--     is_current = TRUE with a 9999-12-31 sentinel valid_to.
--   * For employees with NO history: a single current-only row, valid_from
--     = hire_date, valid_to = 9999-12-31, is_current = TRUE.
--   * A synthetic employee_key = -1 "Unknown" member is added for fact rows
--     whose approver could not be resolved (e.g. approved_by IS NULL).
-- ---------------------------------------------------------------------------

CREATE OR REPLACE TABLE stg_employees_current AS
SELECT * FROM read_csv_auto('outputs/results/harshitha-gajjala/01_foundations/employees_clean.csv');

CREATE OR REPLACE TABLE stg_salary_history AS
SELECT
    employee_id,
    new_salary                      AS salary,
    new_role                        AS role,
    new_level                       AS level,
    CAST(effective_date AS DATE)    AS valid_from,
    change_reason
FROM read_csv_auto('datasets/employees_salary_history.csv');

CREATE OR REPLACE TABLE stg_history_bounds AS
SELECT
    employee_id, salary, role, level, valid_from, change_reason,
    LEAD(valid_from) OVER (PARTITION BY employee_id ORDER BY valid_from) AS next_valid_from
FROM stg_salary_history;

CREATE OR REPLACE TABLE dim_employee AS
WITH history_rows AS (
    SELECT
        h.employee_id,
        c.full_name, c.email, c.department, c.region, c.manager_id,
        c.hire_date, c.status,
        h.role, h.level, h.salary,
        h.valid_from,
        COALESCE(h.next_valid_from - INTERVAL 1 DAY, DATE '9999-12-31')  AS valid_to,
        (h.next_valid_from IS NULL)                                      AS is_current,
        h.change_reason
    FROM stg_history_bounds h
    JOIN stg_employees_current c USING (employee_id)
),
no_history_rows AS (
    SELECT
        c.employee_id,
        c.full_name, c.email, c.department, c.region, c.manager_id,
        c.hire_date, c.status,
        c.role, c.level, c.salary,
        c.hire_date        AS valid_from,
        DATE '9999-12-31'  AS valid_to,
        TRUE                AS is_current,
        'No recorded changes'  AS change_reason
    FROM stg_employees_current c
    WHERE c.employee_id NOT IN (SELECT DISTINCT employee_id FROM stg_salary_history)
),
combined AS (
    SELECT * FROM history_rows
    UNION ALL
    SELECT * FROM no_history_rows
)
SELECT
    ROW_NUMBER() OVER (ORDER BY employee_id, valid_from)  AS employee_key,
    *
FROM combined;

-- Synthetic "Unknown" member for unresolvable FKs (e.g. NULL approved_by)
INSERT INTO dim_employee
SELECT
    -1                    AS employee_key,
    'UNKNOWN'             AS employee_id,
    'Unknown Employee'    AS full_name,
    NULL                  AS email,
    NULL                  AS department,
    NULL                  AS region,
    NULL                  AS manager_id,
    NULL                  AS hire_date,
    NULL                  AS status,
    NULL                  AS role,
    NULL                  AS level,
    NULL                  AS salary,
    DATE '1900-01-01'     AS valid_from,
    DATE '9999-12-31'     AS valid_to,
    TRUE                  AS is_current,
    'Synthetic unknown-member row for unresolved FKs' AS change_reason;

DROP TABLE stg_employees_current;
DROP TABLE stg_salary_history;
DROP TABLE stg_history_bounds;


-- ---------------------------------------------------------------------------
-- bridge_employee_project
-- Design: the source data has no explicit employee<->project assignment
-- table, so the M:N relationship is derived from two observable signals:
--   (a) an employee approved at least one transaction against the project
--   (b) an employee is that project's project_manager_id
-- Both are joined against the CURRENT dim_employee version only — this
-- bridge answers "who is linked to this project today", a snapshot query,
-- not a point-in-time one, so is_current = TRUE is the correct join.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE bridge_employee_project AS
SELECT DISTINCT e.employee_key, p.project_key, 'Approver' AS relationship_type
FROM read_json_auto('datasets/transactions.json') t
JOIN dim_project p  ON p.project_id = t.project_id
JOIN dim_employee e ON e.employee_id = t.approved_by AND e.is_current
WHERE t.approved_by IS NOT NULL

UNION

SELECT DISTINCT e.employee_key, p.project_key, 'Project Manager' AS relationship_type
FROM dim_project p
JOIN dim_employee e ON e.employee_id = p.project_manager_id AND e.is_current;


-- ---------------------------------------------------------------------------
-- fact_transactions
-- Design: grain = one row per transaction_id (50,000 rows). employee_key is
-- resolved via a point-in-time SCD2 join (transaction_date BETWEEN valid_from
-- AND valid_to) so the fact reflects the approver's role/salary AS OF the
-- transaction date, not their current one — this is the whole reason
-- dim_employee is SCD2 rather than a plain dimension. Missing approvers
-- (~2,444 rows) resolve to the synthetic employee_key = -1.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE fact_transactions AS
SELECT
    t.transaction_id                                            AS transaction_key,
    p.project_key,
    COALESCE(e.employee_key, -1)                                AS employee_key,
    v.vendor_key,
    CAST(strftime(CAST(t.transaction_date AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
    t.amount,
    t.category,
    t.payment_status,
    t.currency,
    t.invoice_ref,
    t.approved_by                                               AS approved_by_employee_id
FROM read_json_auto('datasets/transactions.json') t
JOIN dim_project p ON p.project_id = t.project_id
JOIN dim_vendor  v ON v.vendor_id  = t.vendor_id
LEFT JOIN dim_employee e
       ON e.employee_id = t.approved_by
      AND CAST(t.transaction_date AS DATE) BETWEEN e.valid_from AND e.valid_to;


-- ============================================================================
-- SECTION 2 — Validation queries
-- ============================================================================

-- Q1: No employee has more than one current record
SELECT employee_id, COUNT(*) AS current_count
FROM dim_employee
WHERE is_current = TRUE
GROUP BY employee_id
HAVING COUNT(*) > 1;     -- Must return zero rows

-- Q2: Show employees with version history
SELECT employee_id, COUNT(*) AS version_count
FROM dim_employee
WHERE employee_id <> 'UNKNOWN'
GROUP BY employee_id
ORDER BY version_count DESC
LIMIT 10;     -- Expect employees with 2-5 versions

-- Q3: Self-join to detect overlapping validity periods per employee
-- Two DISTINCT versions of the same employee overlap if one's start falls
-- on or before the other's end, and vice versa.
SELECT
    a.employee_id,
    a.employee_key AS version_a_key, a.valid_from AS a_from, a.valid_to AS a_to,
    b.employee_key AS version_b_key, b.valid_from AS b_from, b.valid_to AS b_to
FROM dim_employee a
JOIN dim_employee b
  ON a.employee_id = b.employee_id
 AND a.employee_key < b.employee_key
 AND a.valid_from <= b.valid_to
 AND b.valid_from <= a.valid_to;     -- Must return zero rows
