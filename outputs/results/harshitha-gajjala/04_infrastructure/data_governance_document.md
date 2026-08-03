# Presight — Data Governance Document

**Scope:** `projects.csv`, `employees.csv`, `transactions.json`, `employees_salary_history.csv`
**Author:** Harshitha Gajjala · Pillar 4, Task 4.2

---

## Section 1 — Data inventory

| Dataset | Source system | Format | Update frequency | Volume estimate | Daily growth (est.) |
|---|---|---|---|---|---|
| `projects` | Project/Portfolio Management (PPM) platform | CSV export | Daily batch (on status/budget change) | 500 rows, ~79 KB | ~1–3 new projects/day |
| `employees` | HRIS (Human Resources Information System) | CSV export | Daily batch (on hire/change/exit event) | 1,000 rows, ~120 KB | ~0–2 new hires/day |
| `transactions` | Finance/ERP transactional system | JSON (API export) | Near-real-time (posted throughout each business day) | 50,000 rows, ~10 MB | ~35–50 transactions/day (based on data spanning ~2022–2025) |
| `employees_salary_history` | HRIS — compensation/audit module | CSV export | Event-driven (on hire, promotion, raise) | ~1,826 rows, ~150 KB | ~2–5 new history records/day |

*Volume/growth figures are estimates derived from the dataset's observed date range and row counts — this is a synthetic assessment dataset, not a live production system, so these are not contractual SLAs.*

---

## Section 2 — Data classification

Classification levels: **Public** · **Internal** · **Confidential** · **Personal (PII)**

### `projects.csv`

| Column | Classification | Notes |
|---|---|---|
| project_id | Internal | Business identifier, not sensitive alone |
| project_name | Internal | |
| department | Internal | |
| status | Internal | |
| start_date / end_date | Internal | |
| budget | **Confidential** | Sensitive commercial/financial figure |
| actual_cost | **Confidential** | Sensitive commercial/financial figure |
| project_manager_id | **Personal (PII)** | Pseudonymous identifier — becomes directly identifying once joined with `employees.csv` (name/email). GDPR & UAE PDPL both treat re-identifiable pseudonymous data as personal data. |
| priority | Internal | |
| region | Internal | |

### `employees.csv`

| Column | Classification | Notes |
|---|---|---|
| employee_id | **Personal (PII)** | Direct personal identifier — GDPR, UAE PDPL |
| full_name | **Personal (PII)** | Direct identifier — GDPR, UAE PDPL |
| email | **Personal (PII)** | Direct identifier — GDPR, UAE PDPL |
| department | Internal | |
| role | Internal | Becomes indirectly identifying only when combined with other low-cardinality fields |
| level | Internal | |
| hire_date | **Personal (PII)** | Employment history is personal data — GDPR, UAE PDPL |
| salary | **Personal (PII) + Confidential** | One of the most sensitive fields in this dataset — strict access control required |
| manager_id | **Personal (PII)** | Pseudonymous identifier, same reasoning as `project_manager_id` |
| region | Internal | |
| status (Active/Inactive) | **Personal (PII)** | Reveals current employment status of a named individual |
| years_experience | Internal | |

### `transactions.json`

| Column | Classification | Notes |
|---|---|---|
| transaction_id | Internal | |
| project_id | Internal | |
| vendor_id / vendor_name | **Confidential** | Third-party commercial relationship data |
| category | Internal | |
| amount | **Confidential** | Financial figure |
| currency | Internal | |
| transaction_date | Internal | |
| approved_by | **Personal (PII)** | Pseudonymous employee identifier |
| payment_status | Internal | |
| invoice_ref | **Confidential** | Financial/contractual reference |
| notes | Internal* | *Free text — flag for review before any external sharing since it could incidentally contain personal or confidential detail |

### `employees_salary_history.csv`

| Column | Classification | Notes |
|---|---|---|
| employee_id | **Personal (PII)** | |
| previous_salary / new_salary | **Personal (PII) + Confidential** | Highest sensitivity in this document — historical compensation trail |
| previous_role / new_role | Internal | |
| previous_level / new_level | Internal | |
| effective_date | Internal | |
| change_type | Internal | |
| change_reason | **Confidential** | Can reference performance/disciplinary context in some cases |

**Applicable regulations for all Personal (PII) columns above:** both **GDPR** (if any data subject is an EU resident or the controller/processor has an EU nexus) and **UAE PDPL** (Federal Decree-Law No. 45 of 2021) apply, since the workforce and operations are UAE-based (Abu Dhabi, Dubai, Sharjah, Ajman, Ras Al Khaimah). Salary fields additionally intersect with the UAE Wage Protection System (WPS) and labour-law record-keeping obligations.

---

## Section 3 — Data ownership

| Dataset | Data Owner (role) | Data Steward (role) | Access approver |
|---|---|---|---|
| projects | Head of PMO / VP Operations | Data Engineering Lead | Head of PMO |
| employees | CHRO / Head of HR | HR Systems Analyst | Head of HR |
| transactions | CFO / Head of Finance | Finance Data Analyst | Head of Finance |
| employees_salary_history | CHRO / Head of HR | HR Systems Analyst (restricted) | CHRO **and** Head of Finance (dual sign-off) |

**Owner vs. Steward, in my own words:** the **Data Owner** is the senior business role who is *accountable* for a dataset — they set the policy (who's allowed to touch it, how long it's kept, what "good quality" means for it) but don't necessarily work with the data day to day. The **Data Steward** is the operational role who is *responsible* for actually carrying that policy out — running the quality checks, fixing pipeline issues, documenting the schema, and flagging problems back to the Owner. Accountability sits with the Owner; execution sits with the Steward.

---

## Section 4 — Retention policy

| Dataset | Retention period | Justification | Disposal method | Enforced by |
|---|---|---|---|---|
| projects | 7 years post-closure | Business need (historical reporting/benchmarking) + general UAE commercial record-keeping norms | Archive to cold storage after 2 years, delete at 7 years | Data Engineering + Records Management |
| employees | Employment duration + 2 years post-exit | UAE labour-law dispute window + rehire-history business need | Anonymise (strip direct identifiers, keep aggregate HR analytics) at end of window | HR + Legal/Compliance |
| transactions | 5 years | Aligns with UAE Federal Tax Authority record-keeping requirement (VAT/financial audit) | Archive after 2 years, delete at 5 years unless under audit hold | Finance + Data Engineering |
| **employees_salary_history** | **Employment duration + 7 years post-exit** (longer than plain employee records) | See special consideration below | Anonymise (remove employee_id linkage) rather than hard-delete, preserving aggregate compensation trend data | HR (Steward) + Legal/Compliance, **CHRO sign-off required for any disposal action** |

**Special consideration — `employees_salary_history.csv`:** this table needs materially longer retention than the base employee record for three concrete reasons: (1) **end-of-service gratuity** calculations under UAE labour law depend on the *full* salary history across an employee's entire tenure, not just their final salary, so the record must survive as long as a gratuity dispute could plausibly be raised; (2) **WPS and wage-dispute claims** in UAE labour courts can be filed within a window that extends meaningfully past the standard 2-year employee-record retention; (3) **tax/audit reconstruction** — if a compensation-related audit or dispute arises years later, the full change history (not just current state) is what's actually needed. The 7-year post-exit figure is a deliberately conservative buffer over the 5-year general financial-record norm, specifically because compensation disputes tend to have longer resolution timelines than routine commercial ones.

---

## Section 5 — Access control

Access levels: `None` · `Read` · `Read + Write` · `Full (incl. delete)`

| Persona | Projects | Employees | Transactions | Salary History |
|---|---|---|---|---|
| Data Engineer | Read + Write | Read + Write | Read + Write | **Read** (pipeline/SCD2-build necessity only, via service account, logged) |
| BI Analyst | Read | Read (non-salary fields) | Read | **None** — compensation reporting goes through a separate anonymised/aggregated data mart, never the raw table |
| Finance Team | Read | Read (approver name lookups only) | Read + Write | **None** — Finance's own payroll totals come from the payroll system, not HR's audit trail |
| HR Team | None | Read + Write | None | **Read + Write** — restricted further in practice to HR Business Partners / Comp & Benefits, not all of HR |
| Executive | Read | Read (org-level aggregates) | Read (summary dashboards) | **None** — aggregate compensation benchmarking is available via a separate anonymised reporting layer; even executives don't get raw individual salary history |

**Why salary history is this locked down:** it is simultaneously the most personally sensitive column set in the whole document (individual compensation history) and the most legally consequential (gratuity, tax, wage-dispute exposure). The principle of least privilege here means defaulting every persona to `None` and only granting narrow, logged, purpose-specific exceptions (HR Comp & Benefits for their core job; Data Engineering strictly for building the SCD2 pipeline) rather than broad role-based access.

---

## Section 6 — Data lineage

```mermaid
flowchart LR
    subgraph Sources["Source systems"]
        PPM["PPM Platform"]
        HRIS["HRIS"]
        ERP["Finance / ERP"]
    end

    subgraph Raw["Raw datasets (datasets/)"]
        RP["projects.csv"]
        RE["employees.csv"]
        RT["transactions.json"]
        RH["employees_salary_history.csv"]
    end

    subgraph Clean["Cleaning + DQ (Pillar 1/2/4)"]
        CP["transform_projects()\n+ DQ checks (Task 4.3)"]
        CE["clean_employees()\n+ DQ checks (Task 4.3)"]
        CT["enrich_transactions()\n+ DQ checks (Task 4.3)"]
    end

    subgraph Warehouse["Warehouse (Task 1.2, DuckDB)"]
        DP["dim_project"]
        DEmp["dim_employee (SCD2)"]
        DV["dim_vendor"]
        FT["fact_transactions"]
        BR["bridge_employee_project"]
    end

    subgraph Reporting["Reporting"]
        SQL["Business queries (Task 2.1)"]
        DASH["Dashboard (Task 2.4)"]
        SPARK["Spark aggregates (Pillar 3 — events)"]
    end

    PPM --> RP --> CP --> DP
    HRIS --> RE --> CE --> DEmp
    HRIS --> RH --> CE
    ERP --> RT --> CT --> FT
    DP --> BR
    DEmp --> BR
    DP --> FT
    DEmp --> FT
    DV --> FT
    FT --> SQL --> DASH
    FT --> SPARK
```

**Where quality checks apply:** the DQ framework (Task 4.3) runs at the *raw-to-clean* boundary for all three transformation steps (`transform_projects`, `clean_employees`, `enrich_transactions`) — this is also where the Airflow DQ gate (Pillar 3, Task 3.3) sits, blocking the pipeline before anything reaches the warehouse if completeness drops below threshold. Referential-integrity checks (e.g. `project_manager_id` existing in `employees`) run at the same boundary, before the star schema is built, so bad foreign keys never reach `fact_transactions`.
