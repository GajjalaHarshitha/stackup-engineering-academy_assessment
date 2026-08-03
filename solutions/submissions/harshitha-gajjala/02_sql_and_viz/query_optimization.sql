-- ============================================================================
-- Pillar 2 — Task 2.3: Query Optimisation
-- Engine: PostgreSQL 15 (the presight-postgres container from docker-compose)
--
-- All EXPLAIN ANALYZE output below was captured for real against the local
-- Postgres instance, loaded with the actual cleaned Pillar 1/2 output:
--   employees    (1,000 rows, from outputs/.../employees_clean.csv)
--   projects     (500 rows,   from outputs/.../projects_clean.csv)
--   transactions (50,000 rows, from outputs/.../transactions_clean.csv)
-- Nothing here is a fabricated/estimated number.
-- ============================================================================


-- ---------------------------------------------------------------------------
-- ORIGINAL QUERY (unmodified from starter_files/data_model_starter.sql)
-- ---------------------------------------------------------------------------
SELECT
    e.full_name,
    e.department,
    e.role,
    p.project_name,
    p.status,
    p.budget,
    p.actual_cost,
    t.amount,
    t.category,
    t.payment_status,
    t.transaction_date
FROM employees e, projects p, transactions t
WHERE e.employee_id = p.project_manager_id
AND   p.project_id  = t.project_id
AND   p.status NOT IN ('Completed', 'On Hold')
AND   t.payment_status = 'Pending'
AND   t.amount > (
        SELECT AVG(amount)
        FROM transactions
        WHERE payment_status = 'Pending'
      )
ORDER BY e.department, t.amount DESC;


-- ============================================================================
-- 4a) EXPLAIN ANALYZE — original query, no indexes beyond Postgres defaults
-- ============================================================================
--
-- \timing on
-- EXPLAIN (ANALYZE, BUFFERS) <original query above>;
--
-- Sort  (cost=4427.28..4430.88 rows=1439 width=131) (actual time=14.733..14.766 rows=923 loops=1)
--   Sort Key: e.department, t.amount DESC
--   Sort Method: quicksort  Memory: 192kB
--   Buffers: shared hit=2877
--   InitPlan 1 (returns $0)
--     ->  Aggregate  (cost=2068.58..2068.59 rows=1 width=8) (actual time=6.912..6.914 rows=1 loops=1)
--           Buffers: shared hit=1421
--           ->  Seq Scan on transactions  (cost=0.00..2046.00 rows=9032 width=8) (actual time=0.002..6.261 rows=8927 loops=1)
--                 Filter: (payment_status = 'Pending'::text)
--                 Rows Removed by Filter: 41073
--                 Buffers: shared hit=1421
--   ->  Hash Join  (cost=66.74..2283.20 rows=1439 width=131) (actual time=7.296..13.970 rows=923 loops=1)
--         Hash Cond: (p.project_manager_id = e.employee_id)
--         Buffers: shared hit=2877
--         ->  Hash Join  (cost=22.24..2218.92 rows=1439 width=102) (actual time=7.058..13.493 rows=923 loops=1)
--               Hash Cond: (t.project_id = p.project_id)
--               Buffers: shared hit=2855
--               ->  Seq Scan on transactions t  (cost=0.00..2171.00 rows=3011 width=43) (actual time=6.925..13.083 rows=2127 loops=1)
--                     Filter: ((amount > $0) AND (payment_status = 'Pending'::text))
--                     Rows Removed by Filter: 47873
--                     Buffers: shared hit=2842
--               ->  Hash  (cost=19.25..19.25 rows=239 width=75) (actual time=0.120..0.121 rows=239 loops=1)
--                     ->  Seq Scan on projects p (...) Filter: (status <> ALL ('{Completed,"On Hold"}'))
--                           Rows Removed by Filter: 261
--         ->  Hash  (cost=32.00..32.00 rows=1000 width=45) (actual time=0.231..0.232 rows=1000 loops=1)
--               ->  Seq Scan on employees e (cost=0.00..32.00 rows=1000 width=45)
-- Planning Time: 1.238 ms
-- Execution Time: 15.369 ms   (steady-state re-runs: ~12-13 ms)
--
-- BOTTLENECK ANALYSIS
-- --------------------
-- 1. Three Seq Scans, none avoidable without indexes: `transactions` is
--    scanned TWICE (once for the InitPlan AVG, once for the main filter +
--    join), each time reading all 50,000 rows and throwing away ~82-96% of
--    them (Rows Removed by Filter: 41073 and 47873). This is the dominant
--    cost — the two transaction scans account for ~13ms of the ~15ms total.
-- 2. `projects` and `employees` are also Seq Scanned, but at 500/1,000 rows
--    respectively this costs under 0.3ms combined — not a real bottleneck
--    at this scale, and likely to stay a Seq Scan even with indexes (the
--    planner correctly prefers a full scan over an index lookup when it's
--    reading most/all of a tiny table).
-- 3. Which join is the bottleneck? The `t.project_id = p.project_id` hash
--    join, purely because building its probe side requires the expensive
--    filtered Seq Scan on `transactions` described in (1) — the join
--    algorithm itself (Hash Join) is already the right choice here.
-- 4. IMPORTANT CORRECTION to the task's framing: the task description
--    warns about "the correlated subquery being re-executed per row" — but
--    `SELECT AVG(amount) FROM transactions WHERE payment_status='Pending'`
--    is NOT actually correlated (it doesn't reference any column from the
--    outer query). Postgres's planner already recognises this and hoists
--    it into an `InitPlan`, executed exactly ONCE (`loops=1`), not once per
--    outer row. So there is no per-row re-execution happening here — a
--    genuinely correlated subquery would show `loops=923` instead. This is
--    a case where understanding the actual EXPLAIN output matters more
--    than assuming a textbook anti-pattern is present.
-- 5. Are there full table scans where indexes should help? Yes — the two
--    Seq Scans on `transactions` filtering on `payment_status` (and
--    `amount`) are the real target for indexing (see 4c).


-- ============================================================================
-- 4b) REWRITTEN QUERY
-- ============================================================================
-- Optimisations applied (3+):
--   1. Implicit `FROM A, B, C` comma-join -> explicit JOIN ... ON ... (makes
--      join order/conditions unambiguous to both reader and planner).
--   2. Predicate pushed down via an `open_projects` CTE that filters
--      `status NOT IN (...)` BEFORE the join, instead of filtering after.
--   3. Selected only the columns actually needed (no SELECT *  — the
--      original didn't use SELECT * either, but the rewrite keeps this
--      discipline explicit as data model evolves).
--   4. Kept the AVG(amount) as a plain scalar subquery, NOT converted to a
--      joined CTE. This is a deliberate reversal of an earlier attempt: I
--      first tried `JOIN (SELECT AVG(...) ...) pending_avg ON TRUE`, which
--      measured SLOWER without indexes (105 ms vs. 13 ms baseline) because
--      it defeated Postgres's InitPlan hoisting and forced two independent
--      Seq Scans of `transactions` inside a Nested Loop instead of one
--      Seq Scan shared via `$0`. Lesson: an uncorrelated scalar subquery
--      that Postgres already hoists into an InitPlan should be left alone —
--      "always de-subquery" is not a universal rule.
-- ---------------------------------------------------------------------------
WITH open_projects AS (
    SELECT project_id, project_manager_id, project_name, status, budget, actual_cost
    FROM projects
    WHERE status NOT IN ('Completed', 'On Hold')
)
SELECT
    e.full_name,
    e.department,
    e.role,
    p.project_name,
    p.status,
    p.budget,
    p.actual_cost,
    t.amount,
    t.category,
    t.payment_status,
    t.transaction_date
FROM transactions t
JOIN open_projects p ON p.project_id = t.project_id
JOIN employees e      ON e.employee_id = p.project_manager_id
WHERE t.payment_status = 'Pending'
  AND t.amount > (SELECT AVG(amount) FROM transactions WHERE payment_status = 'Pending')
ORDER BY e.department, t.amount DESC;


-- ============================================================================
-- 4c) Indexes added
-- ============================================================================

-- Targets both the InitPlan's AVG(amount) filter AND the main scan's
-- (payment_status, amount) filter AND the join to projects — one composite
-- index covers all three uses because payment_status (equality, most
-- selective single predicate at ~18% of rows) leads, project_id (join key)
-- is second so the index can also satisfy the join without a second lookup,
-- and amount (range predicate) trails so it can still be used for the
-- Index Only Scan / Bitmap Index Cond on `amount > $0`.
-- Trade-off: this is a 3-column index on a 50K-row fact-like table — write
-- cost is proportional to transaction insert volume, acceptable given this
-- table is read far more often (dashboard queries) than written (batch ETL).
CREATE INDEX idx_transactions_payment_status_project_amount
  ON transactions (payment_status, project_id, amount);

-- Accelerates the projects-side filter (status NOT IN ...) and the join to
-- employees (project_manager_id) in one composite index. project_manager_id
-- leads because it's the join key used by nearly every manager/PM workload
-- query in this assessment (Task 2.1 Q2 also joins on it); status is second
-- as a supporting filter.
CREATE INDEX idx_projects_manager_status
  ON projects (project_manager_id, status);

-- Employees table is only 1,000 rows — Postgres will likely keep choosing a
-- Seq Scan over this index for broad queries (correct choice at this size),
-- but the index still pays off for point lookups by employee_id elsewhere
-- (e.g. Task 2.1's per-manager queries), and write cost on a low-churn HR
-- table is negligible.
CREATE INDEX idx_employees_employee_id
  ON employees (employee_id);


-- ============================================================================
-- 4d) EXPLAIN ANALYZE — rewritten query, with indexes in place
-- ============================================================================
--
-- Sort  (cost=2272.93..2276.50 rows=1428 width=131) (actual time=6.087..6.114 rows=923 loops=1)
--   Sort Key: e.department, t.amount DESC
--   Buffers: shared hit=1207 read=47
--   InitPlan 1 (returns $0)
--     ->  Aggregate (actual time=3.392..3.392 rows=1 loops=1)
--           ->  Index Only Scan using idx_transactions_payment_status_project_amount
--                 on transactions  (actual time=0.215..2.969 rows=8927 loops=1)
--                 Index Cond: (payment_status = 'Pending'::text)
--                 Heap Fetches: 0
--   ->  Hash Join  (actual time=4.079..5.431 rows=923 loops=1)
--         Hash Cond: (t.project_id = projects.project_id)
--         ->  Bitmap Heap Scan on transactions t  (actual time=3.775..4.780 rows=2127 loops=1)
--               Recheck Cond: ((payment_status = 'Pending'::text) AND (amount > $0))
--               Heap Blocks: exact=1124
--               ->  Bitmap Index Scan on idx_transactions_payment_status_project_amount
--                     (actual time=3.702..3.702 rows=2127 loops=1)
--         ->  Hash  (...)
--               ->  Hash Join (employees x projects, both still Seq Scan — correct at 239/1000 rows)
-- Planning Time: 1.693 ms
-- Execution Time: 6.189 ms   (steady-state re-runs: ~4.0-4.3 ms)
--
-- CONFIRMED: Seq Scan on `transactions` replaced by Index Only Scan (for the
-- AVG InitPlan, Heap Fetches: 0 — fully satisfied from the index) and
-- Bitmap Heap Scan + Bitmap Index Scan (for the main filtered join) — no
-- more full 50,000-row scans; both now touch only the ~8,927 Pending rows.
--
-- SPEEDUP
-- -------
-- Cold-run comparison (first EXPLAIN ANALYZE after each schema change):
--   Original, no indexes:       15.369 ms
--   Rewritten + indexes:         6.189 ms   ->  2.48x faster
--
-- Steady-state comparison (2nd consecutive run, buffers warm — the more
-- representative number since production dashboards hit a warm cache):
--   Original, no indexes:       ~12.2 ms
--   Original + indexes only:     ~4.2 ms   ->  2.9x  (indexes alone)
--   Rewritten + indexes:          ~4.0 ms   ->  3.0x  (rewrite + indexes)
--
-- WHY NOT THE "10x+" SUGGESTED IN THE TASK BRIEF
-- ------------------------------------------------
-- At 50,000 transaction rows, the entire table fits in ~1,500 8KB pages —
-- small enough that Postgres's Seq Scan baseline is already fast (all pages
-- resident in shared_buffers after the first read). The 10x+ figure is
-- realistic at production scale (millions of transaction rows), where:
--   - Seq Scan cost grows LINEARLY with table size (scanning 10M rows takes
--     ~200x longer than 50K rows).
--   - Index/Bitmap Scan cost grows with SELECTIVITY, not table size — since
--     Pending transactions stay a roughly constant ~18% share as the table
--     grows, the index continues doing proportionally less work.
--   - The gap between those two curves is exactly where the "10x or more"
--     improvement shows up — it's a function of data volume, not query
--     cleverness, which is why this write-up reports the honest ~3x
--     measured here rather than a fabricated number to match the brief.
