# Submission Notes — Harshitha Gajjala

Summary of key decisions, assumptions, and notable findings across all 4 pillars. All numbers referenced below are real, verified results from the actual datasets — not estimates.

---

## Pillar 1 — Foundations

**Task 1.1 (projects.csv):** Status strings standardised via `.str.title()`; null `budget`/`actual_cost` filled with 0 (documented assumption, not silently dropped). `risk_level` logic is order-dependent — `High` (Critical priority or over-budget) is applied *after* `Medium`, so it correctly overrides rather than gets overridden.

**Task 1.3 (employees.csv):** Found and fixed 6 real, verified data quality issues (not guessed): 10 missing emails, 5 rows with invalid `hire_date` (`"-999"`), 3 rows with implausible `hire_date` (`"99999-01-01"`), 5 negative `years_experience` values, 3 Junior-level employees with Director-level salaries (capped to each level's IQR bound), and 1 employee listed as their own manager.

**Task 1.2 (star schema, SCD2):** Key assumption — `employees_salary_history.csv` only tracks salary/role/level changes, so every historical `dim_employee` version carries forward the employee's *current* value for untracked attributes (name, email, department, etc.), since the source data has no history for those fields. A synthetic `employee_key = -1` "Unknown" row handles unresolved FKs (e.g. transactions with no approver). `bridge_employee_project` is derived (no explicit source table exists) from `project_manager_id` and transaction `approved_by`, documented as a design decision, not discovered data.

---

## Pillar 2 — SQL & Visualization

**Task 2.1:** Q2 (managers with >3 active projects) and Q3 (vendors >5% of spend) both legitimately return **zero rows** — verified this isn't a bug: the busiest manager has exactly 3 active projects, and the top vendor is only 4.36% of spend (well-diversified across 25 vendors). Documented directly in `queries.sql` so it isn't mistaken for broken SQL during review.

**Task 2.2:** Null-handling documented explicitly: `amount` nulls stay `NaN` (740 rows — genuinely unknown, not zero) with a separate `amount_aed` column zero-filled for safe aggregation; `approved_by` nulls stay null with `is_approved` derived rather than fabricating an approver.

**Task 2.3:** Used a real Postgres instance (not just DuckDB) specifically to get genuine `EXPLAIN ANALYZE` output. Measured combined speedup is **~3x**, not the "10x+" the task brief suggests — documented why: at 50K rows the whole table fits in shared buffers, so Postgres's Seq Scan baseline is already fast; the 10x+ gap only shows up at production scale. Also documented a real mistake made and reversed mid-process: an early rewrite that replaced the scalar `AVG` subquery with a joined CTE was actually *slower without indexes* (it defeated Postgres's automatic `InitPlan` hoisting) — kept in the write-up as a lesson, not edited out.

**Task 2.4:** Built as a real, live Power BI dashboard once Power BI Desktop became available (a matplotlib PDF mockup was the original fallback while it wasn't). Two genuine DAX bugs were hit and fixed while building the vendor-concentration donut's "top 5 + Other" grouping: (1) a row-context collision inside a `CALCULATE`-in-`RANKX` calculated column caused every vendor to rank #1 — fixed by ranking off an already-`ALLEXCEPT`-computed helper column instead of re-deriving the sum; (2) `RANKX`'s default "Skip" tie-handling then caused only rank 1 to ever qualify — fixed by adding the `Dense` tie parameter. Final `.pbix` is at `outputs/presight_dashboard.pbix`.

---

## Pillar 3 — Big Data Processing

**Windows-specific workarounds (documented in `spark_pipeline.py`'s own docstring):** This machine has no `winutils.exe`/`hadoop.dll`, which Spark's Hadoop-backed local file I/O needs on Windows. Deliberately did **not** download that binary (unverified third-party executable, outside what I'll fetch and run). Instead: file reads go through plain Python + an RDD (bypassing Hadoop's `FileSystem` for input), and the 5 output tables are written via pandas/pyarrow instead of Spark's native writer. `PYSPARK_PYTHON` is pinned to `sys.executable` to stop Spark's workers from resolving to the Windows Store Python stub.

**Task 3.1 escalation matching:** the first approach (pair the k-th `escalation_raised` with the k-th `escalation_resolved` per project) produced physically impossible *negative* resolution times on 35% of rows once checked against real data — projects don't cleanly alternate raise/resolve. Replaced with a greedy "earliest still-unclaimed resolve after this raise" match, verified against a real multi-escalation project by hand.

**Task 3.3 (Airflow):** The DAG is self-contained (duplicates condensed Pillar 1/2 logic) because `docker-compose.yml` only mounts `datasets/`, `outputs/`, and `starter_files/` into the Airflow containers — it can't see the rest of the repo. Important gotcha discovered and fixed: because `starter_files/` is bind-mounted as the container's DAGs folder, deploying/testing the DAG via `docker cp`/`docker exec` directly mutates the host's read-only `starter_files/` directory. This was caught, and `starter_files/` was restored to its original 5 files — the working DAG lives only in `solutions/.../airflow_dag.py`. A standalone test (`test_dq_gate.py`) proves the DQ gate's `ValueError` genuinely blocks on corrupted data, not just that it passes on clean data.

---

## Pillar 4 — Infrastructure & Governance

**Task 4.1:** `Dockerfile` installs from a *scoped* `requirements-etl.txt` (pandas/numpy only), not the full repo `requirements.txt` — installing PySpark/Airflow/great-expectations into this image would balloon it to hundreds of MB and defeat the point of the multi-stage build. A real bug was found and fixed while testing: Git Bash's automatic path conversion silently mangled the container-side `-v` mount argument (`/app/outputs` → a bogus Windows path), making output files vanish; fixed with `MSYS_NO_PATHCONV=1`.

**Task 4.2:** Governance document covers all 4 datasets. `employees_salary_history.csv` gets a longer, separately-justified retention period (employment duration + 7 years post-exit) tied to UAE gratuity/wage-dispute/tax-audit timelines, not just the general 5-year commercial-record norm.

**Task 4.3:** Config-driven framework (`DQ_CONFIG` dict), run against **raw** (pre-cleaning) data deliberately, to prove it actually detects real issues rather than trivially passing on already-clean data. It re-surfaced the same issues found by hand in Pillar 1, plus two new ones caught only by this later, more systematic pass: `EMP0000` is a legitimate sentinel ("no manager") that needed an explicit exception rather than being flagged as an orphaned foreign key, and `currency` was excluded from the distribution-skew check since it's a legitimately constant column (single-currency system) that would otherwise fail that check on every run with zero diagnostic value.

---

## Environment gaps found and fixed in `requirements.txt`

`pyspark` and `psycopg2-binary` were both missing from the original `requirements.txt` despite being required by the README's own dependency table (PySpark) and by Task 2.3 (Postgres connectivity) — added with comments explaining why. `matplotlib` was added temporarily for the Pillar 2.4 PDF mockup fallback and removed again once the real Power BI dashboard replaced it.

## Known limitations

- Local machine performance: the Spark pipeline takes ~16 minutes end-to-end on this Windows setup (workarounds above add overhead); still well within a reasonable bound for ~100K events, just not the wall-clock time a native Linux/proper Hadoop setup would show.
- `outputs/presight_dashboard.pbix` was hand-built interactively in Power BI Desktop rather than generated by a script — it is not reproducible by re-running code, unlike every other deliverable in this submission.
