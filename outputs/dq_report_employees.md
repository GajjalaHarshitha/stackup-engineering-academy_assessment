# Data Quality Report — employees

**Checks run:** 8 | **Passed:** 3 | **Failed:** 5

## Completeness — PASS

| Column | Completeness |
|---|---|
| employee_id | 100.0% |
| full_name | 100.0% |
| email | 99.0% |
| department | 100.0% |
| role | 100.0% |
| level | 100.0% |
| hire_date | 100.0% |
| salary | 100.0% |
| manager_id | 100.0% |
| region | 100.0% |
| status | 100.0% |
| years_experience | 100.0% |

## Uniqueness — PASS

employee_id: 1000 unique / 1000 total

## Validity Numeric — FAIL

salary: 0 value(s) below minimum (10000), 0 value(s) above maximum (80000); years_experience: 5 value(s) below minimum (0), 0 value(s) above maximum (50)

## Validity Date — FAIL

hire_date: 8 unparseable value(s), 0 future-dated value(s) (not allowed)

## Consistency — FAIL

salary within level-specific bounds: 3 violation(s)

## Referential Integrity — PASS

manager_id -> employees.employee_id: 0 orphaned value(s)

## Distribution — FAIL

department: top value share = 9.8%; level: top value share = 36.6%; region: top value share = 43.4%; status: top value share = 96.0%

## Outliers — FAIL

salary: 17 value(s) > 3 std dev from mean (mean=26461.5, std=11297.0); years_experience: 13 value(s) > 3 std dev from mean (mean=6.3, std=4.7)

