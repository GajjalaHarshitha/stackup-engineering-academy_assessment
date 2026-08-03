"""
Loads the Pillar 1/2 cleaned CSVs into flat tables (employees, projects,
transactions) in a local Postgres database, for Task 2.3's EXPLAIN ANALYZE
work — the star schema from data_model.sql isn't used here because the
original slow query (starter_files/data_model_starter.sql, Section 4)
targets plain OLTP-style table names, not the warehouse layer.

Prerequisite: `docker compose up -d` (starts presight-postgres on :5432).

Run: python solutions/submissions/harshitha-gajjala/02_sql_and_viz/load_postgres_for_optimization.py
"""

import os
import psycopg2
import pandas as pd
from sqlalchemy import create_engine

PG_HOST, PG_PORT, PG_USER, PG_PASSWORD = "localhost", 5432, "presight", "presight123"
DB_NAME = "presight_dw"

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):
    BASE_DIR = os.path.dirname(BASE_DIR)
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "02_sql_and_viz")


def ensure_database():
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, dbname="airflow")
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DB_NAME,))
    if not cur.fetchone():
        cur.execute(f"CREATE DATABASE {DB_NAME}")
        print(f"Created database {DB_NAME}")
    conn.close()


def load_tables():
    engine = create_engine(f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{DB_NAME}")
    for name in ("projects", "employees", "transactions"):
        df = pd.read_csv(os.path.join(OUTPUT_DIR, f"{name}_clean.csv"))
        df.to_sql(name, engine, if_exists="replace", index=False)
        print(f"Loaded {name}: {len(df)} rows")


def create_indexes():
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, dbname=DB_NAME)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_transactions_payment_status_project_amount
          ON transactions (payment_status, project_id, amount);
        CREATE INDEX IF NOT EXISTS idx_projects_manager_status
          ON projects (project_manager_id, status);
        CREATE INDEX IF NOT EXISTS idx_employees_employee_id
          ON employees (employee_id);
        ANALYZE;
    """)
    print("Indexes created and ANALYZE run.")
    conn.close()


if __name__ == "__main__":
    ensure_database()
    load_tables()
    create_indexes()
    print("Ready for query_optimization.sql — connect with: "
          f"psql -h {PG_HOST} -p {PG_PORT} -U {PG_USER} -d {DB_NAME}")
