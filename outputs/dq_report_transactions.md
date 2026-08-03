# Data Quality Report — transactions

**Checks run:** 9 | **Passed:** 5 | **Failed:** 4

## Completeness — FAIL

| Column | Completeness |
|---|---|
| transaction_id | 100.0% |
| project_id | 100.0% |
| vendor_id | 100.0% |
| vendor_name | 100.0% |
| category | 100.0% |
| amount | 98.5% |
| currency | 100.0% |
| transaction_date | 100.0% |
| approved_by | 95.1% |
| payment_status | 100.0% |
| invoice_ref | 100.0% |
| notes | 78.5% |

**Failed columns (below threshold):** notes

## Uniqueness — PASS

transaction_id: 50000 unique / 50000 total

## Validity Numeric — PASS

amount: 0 value(s) below minimum (0), 0 value(s) above maximum (850000)

## Validity Date — FAIL

transaction_date: 0 unparseable value(s), 2 future-dated value(s) (not allowed)

## Consistency — PASS

amount >= 0: 0 violation(s)

## Referential Integrity — PASS

project_id -> projects.project_id: 0 orphaned value(s); approved_by -> employees.employee_id: 0 orphaned value(s)

## Distribution — FAIL

category: top value share = 20.3%; payment_status: top value share = 75.1%

## Freshness — PASS

Most recent transaction_date: 2026-08-04 (-4 days old, threshold 30)

## Outliers — FAIL

amount: 1593 value(s) > 3 std dev from mean (mean=62848.4, std=118166.9)

