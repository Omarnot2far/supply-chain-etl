# load.py
# PURPOSE: Load the cleaned Parquet files into DuckDB — a queryable SQL database
# This is the L (Load) step of ETL.

import os
import duckdb    # DuckDB: a full SQL database that runs inside your Python process
import pandas as pd

PROCESSED_DIR = os.path.join("data", "processed")
DB_PATH       = os.path.join("data", "ecommerce.duckdb")  # the database file we'll create

def load_to_duckdb(fact, kpis):
    """
    Load DataFrames into DuckDB tables and run a few validation queries.
    
    DuckDB can read a pandas DataFrame directly — no CSV export needed.
    Think of DuckDB as SQLite but designed for analytics (fast on millions of rows).
    """

    # duckdb.connect() creates (or opens) a database file at the given path
    # Using "with" ensures the connection is properly closed when we're done
    with duckdb.connect(DB_PATH) as con:

        # --- Create tables ---
        # "CREATE OR REPLACE TABLE" drops the old table if it exists and creates a fresh one
        # This makes our pipeline idempotent — safe to run multiple times
        
        # Register the DataFrame as a temporary view DuckDB can see, then CREATE from it
        # (DuckDB can reference Python DataFrames directly by variable name in SQL!)
        con.register("fact_df", fact)
        con.execute("""
            CREATE OR REPLACE TABLE order_fact AS
            SELECT * FROM fact_df
        """)
        print(f"  ✓ Table 'order_fact' created")

        con.register("kpis_df", kpis)
        con.execute("""
            CREATE OR REPLACE TABLE category_kpis AS
            SELECT * FROM kpis_df
        """)
        print(f"  ✓ Table 'category_kpis' created")

        # --- Validate: run a quick SQL query and print results ---
        print("\n--- Top 5 categories by revenue ---")
        
        # .execute() runs SQL; .df() converts the result to a pandas DataFrame
        result = con.execute("""
            SELECT
                product_category_name   AS category,
                total_orders,
                total_revenue,
                on_time_rate            AS on_time_pct
            FROM category_kpis
            ORDER BY total_revenue DESC
            LIMIT 5
        """).df()
        
        # .to_string(index=False) prints the DataFrame as a table without row numbers
        print(result.to_string(index=False))

        # --- Another query: delivery performance overview ---
        print("\n--- Delivery performance ---")
        delivery = con.execute("""
            SELECT
                order_status,
                COUNT(DISTINCT order_id)        AS orders,
                ROUND(AVG(delivery_days), 1)    AS avg_days_to_deliver
            FROM order_fact
            WHERE order_status = 'delivered'
            GROUP BY order_status
        """).df()
        print(delivery.to_string(index=False))

        # --- Show all tables in the database ---
        tables = con.execute("SHOW TABLES").df()
        print(f"\n  Tables in database: {tables['name'].tolist()}")

    print(f"\n✓ Database saved to: {DB_PATH}")
    print("  You can query it any time with: duckdb.connect('data/ecommerce.duckdb')")

def load(fact=None, kpis=None):
    """Main load function. Can accept DataFrames directly, or reads from Parquet files."""
    
    # If DataFrames weren't passed in, read them from the saved Parquet files
    if fact is None:
        fact = pd.read_parquet(os.path.join(PROCESSED_DIR, "order_fact.parquet"))
    if kpis is None:
        kpis = pd.read_parquet(os.path.join(PROCESSED_DIR, "category_kpis.parquet"))

    load_to_duckdb(fact, kpis)
    print("\n✓ Load complete")

if __name__ == "__main__":
    load()