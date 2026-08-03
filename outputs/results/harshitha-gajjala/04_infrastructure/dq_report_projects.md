# Data Quality Report — projects

**Checks run:** 7 | **Passed:** 5 | **Failed:** 2

## Completeness — FAIL

| Column | Completeness |
|---|---|
| project_id | 100.0% |
| project_name | 100.0% |
| department | 100.0% |
| status | 100.0% |
| start_date | 87.0% |
| end_date | 42.8% |
| budget | 93.6% |
| actual_cost | 88.0% |
| project_manager_id | 100.0% |
| priority | 100.0% |
| region | 100.0% |

**Failed columns (below threshold):** start_date, end_date, actual_cost

## Uniqueness — PASS

project_id: 500 unique / 500 total

## Validity Numeric — PASS

budget: 0 value(s) below minimum (0), 0 value(s) above maximum (3000000); actual_cost: 0 value(s) below minimum (0), 0 value(s) above maximum (3000000)

## Validity Date — PASS

start_date: 0 unparseable value(s); end_date: 0 unparseable value(s)

## Consistency — PASS

start_date < end_date: 0 violation(s); actual_cost >= 0: 0 violation(s)

## Referential Integrity — PASS

project_manager_id -> employees.employee_id: 0 orphaned value(s)

## Distribution — FAIL

department: top value share = 9.8%; status: top value share = 42.8%; region: top value share = 44.0%

