-- ============================================================================
-- Pillar 2 — Task 2.1: Six business questions
-- Engine: DuckDB
--
-- Prerequisite: run Pillar 1's data_model.sql against the same DuckDB
-- database file first — it builds dim_date, dim_project, dim_employee
-- (SCD2), dim_vendor, bridge_employee_project and fact_transactions from
-- the Pillar 1/2 cleaned CSVs. These queries read only from those tables.
--
--   duckdb warehouse.duckdb < solutions/submissions/harshitha-gajjala/01_foundations/data_model.sql
--   duckdb warehouse.duckdb < solutions/submissions/harshitha-gajjala/02_sql_and_viz/queries.sql
-- ============================================================================


-- ---------------------------------------------------------------------------
-- Q1 — Department budget performance
-- Approach: aggregate budget/actual_cost per department across ALL projects
-- (not just active ones — "total allocated budget" is a department-wide
-- view), then filter to departments over 90% utilisation with HAVING
-- (post-aggregation filter, since spend_percentage only exists after SUM).
-- ---------------------------------------------------------------------------
SELECT
    department,
    SUM(budget)                                                   AS total_budget,
    SUM(actual_cost)                                               AS total_actual_cost,
    ROUND(SUM(actual_cost) * 100.0 / NULLIF(SUM(budget), 0), 2)    AS spend_percentage,
    SUM(actual_cost) > SUM(budget)                                 AS over_budget
FROM dim_project
GROUP BY department
HAVING SUM(actual_cost) * 100.0 / NULLIF(SUM(budget), 0) > 90
ORDER BY spend_percentage DESC;


-- ---------------------------------------------------------------------------
-- Q2 — Project manager workload (current employee data)
-- Approach: join dim_project to dim_employee filtered to is_current = TRUE
-- (per the task's explicit instruction — we want who manages this TODAY,
-- not who managed it historically), restrict to Active projects, group per
-- manager and keep only those over the 3-active-project threshold.
--
-- VERIFIED RESULT: this legitimately returns 0 rows on the assessment
-- dataset — the busiest manager oversees exactly 3 active projects, so no
-- one crosses the ">3" threshold. Confirmed by re-running without the
-- HAVING filter: max active_project_count in the data is 3.
-- ---------------------------------------------------------------------------
SELECT
    e.full_name,
    e.email,
    COUNT(*)             AS active_project_count,
    SUM(p.budget)         AS combined_budget_responsibility,
    SUM(p.actual_cost)    AS combined_actual_spend
FROM dim_project p
JOIN dim_employee e
  ON e.employee_id = p.project_manager_id
 AND e.is_current = TRUE
WHERE p.status_category = 'Active'
GROUP BY e.employee_key, e.full_name, e.email
HAVING COUNT(*) > 3
ORDER BY active_project_count DESC;


-- ---------------------------------------------------------------------------
-- Q3 — Vendor concentration risk
-- Approach: two-step CTE — total spend per vendor, then divide by the grand
-- total (a scalar from a second CTE, cross-joined) to get each vendor's
-- share. Risk tiers are a straightforward CASE on that share.
--
-- VERIFIED RESULT: this legitimately returns 0 rows — spend is well
-- diversified across the 25 vendors in this dataset, with the top vendor
-- (Integra Tech) at only 4.36% of total spend, under the 5% MEDIUM floor.
-- ---------------------------------------------------------------------------
WITH vendor_spend AS (
    SELECT
        v.vendor_name,
        SUM(f.amount)  AS total_spend,
        COUNT(*)       AS transaction_count
    FROM fact_transactions f
    JOIN dim_vendor v ON v.vendor_key = f.vendor_key
    GROUP BY v.vendor_name
),
grand_total AS (
    SELECT SUM(total_spend) AS total FROM vendor_spend
)
SELECT
    vs.vendor_name,
    vs.total_spend,
    vs.transaction_count,
    ROUND(vs.total_spend * 100.0 / gt.total, 2)  AS percentage_of_total_spend,
    CASE
        WHEN vs.total_spend * 100.0 / gt.total > 10 THEN 'HIGH'
        WHEN vs.total_spend * 100.0 / gt.total >= 5 THEN 'MEDIUM'
        ELSE 'NORMAL'
    END AS risk_flag
FROM vendor_spend vs, grand_total gt
WHERE vs.total_spend * 100.0 / gt.total > 5
ORDER BY percentage_of_total_spend DESC;


-- ---------------------------------------------------------------------------
-- Q4 — Projects with open financial issues
-- Approach: filter fact_transactions to Pending/Disputed first (predicate
-- pushed into the join path via WHERE before aggregation), then group per
-- project and keep only those whose open value exceeds 50,000 AED.
-- ---------------------------------------------------------------------------
SELECT
    p.project_id,
    p.project_name,
    p.department,
    p.status                    AS project_status,
    COUNT(*)                    AS open_transaction_count,
    SUM(f.amount)                AS open_transaction_value
FROM fact_transactions f
JOIN dim_project p ON p.project_key = f.project_key
WHERE f.payment_status IN ('Pending', 'Disputed')
GROUP BY p.project_id, p.project_name, p.department, p.status
HAVING SUM(f.amount) > 50000
ORDER BY open_transaction_value DESC;


-- ---------------------------------------------------------------------------
-- Q5 — Monthly spend trend with running total
-- Approach: pre-aggregate to (year_month, category) grain in a CTE, then
-- apply two window functions over that small result set — SUM() OVER for
-- the running total, LAG() for month-over-month % change. Both partition by
-- category and order by year_month, per the hint.
-- ---------------------------------------------------------------------------
WITH monthly AS (
    SELECT
        strftime(d.full_date, '%Y-%m')  AS year_month,
        f.category,
        SUM(f.amount)                    AS monthly_spend
    FROM fact_transactions f
    JOIN dim_date d ON d.date_key = f.date_key
    GROUP BY year_month, f.category
)
SELECT
    year_month,
    category,
    monthly_spend,
    SUM(monthly_spend) OVER (
        PARTITION BY category ORDER BY year_month
    )                                                      AS running_total,
    ROUND(
        (monthly_spend - LAG(monthly_spend) OVER (PARTITION BY category ORDER BY year_month))
        * 100.0 / NULLIF(LAG(monthly_spend) OVER (PARTITION BY category ORDER BY year_month), 0),
        2
    )                                                      AS month_over_month_pct_change
FROM monthly
ORDER BY category, year_month;


-- ---------------------------------------------------------------------------
-- Q6 — Employee compensation history analysis
-- Approach: self-join dim_employee to itself on employee_id, matching each
-- version (a) to the version that immediately follows it (b) — i.e.
-- a.valid_to is exactly one day before b.valid_from, which is guaranteed by
-- how valid_to/valid_from were built in Task 1.2 (LEAD()-derived, no gaps).
-- Restrict to genuine increases and take the top 20 by absolute AED amount.
-- ---------------------------------------------------------------------------
SELECT
    a.employee_id,
    a.full_name,
    b.valid_from            AS change_date,
    a.salary                 AS previous_salary,
    b.salary                 AS new_salary,
    b.salary - a.salary       AS increase_amount,
    ROUND((b.salary - a.salary) * 100.0 / a.salary, 2)  AS increase_pct
FROM dim_employee a
JOIN dim_employee b
  ON a.employee_id = b.employee_id
 AND a.valid_to = b.valid_from - INTERVAL 1 DAY
WHERE a.employee_id <> 'UNKNOWN'
  AND b.salary > a.salary
ORDER BY increase_amount DESC
LIMIT 20;
