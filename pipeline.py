# pipeline.py
# PURPOSE: Run the full ETL pipeline in one command — Extract → Transform → Load
# This is the entry point. In production, Airflow would call this file on a schedule.

import time                          # for measuring how long each step takes
from extract   import extract        # import the extract() function from extract.py
from transform import transform      # same for transform
from load      import load           # same for load

def run_pipeline():
    """Run all three ETL steps in sequence and report timing."""
    
    print("=" * 50)
    print("  SUPPLY CHAIN ETL PIPELINE")
    print("=" * 50)

    total_start = time.time()   # record the start time (seconds since epoch)

    # --- Step 1: Extract ---
    print("\n[1/3] EXTRACT")
    print("-" * 30)
    t = time.time()
    extract()                          # calls the function from extract.py
    print(f"  Time: {time.time()-t:.1f}s")

    # --- Step 2: Transform ---
    print("\n[2/3] TRANSFORM")
    print("-" * 30)
    t = time.time()
    fact, kpis = transform()           # transform returns two DataFrames
    print(f"  Time: {time.time()-t:.1f}s")

    # --- Step 3: Load ---
    print("\n[3/3] LOAD")
    print("-" * 30)
    t = time.time()
    load(fact, kpis)                   # pass DataFrames directly — skips re-reading Parquet
    print(f"  Time: {time.time()-t:.1f}s")

    # --- Summary ---
    total = time.time() - total_start
    print("\n" + "=" * 50)
    print(f"  PIPELINE COMPLETE in {total:.1f}s")
    print("  Output:")
    print("    data/processed/order_fact.parquet")
    print("    data/processed/category_kpis.parquet")
    print("    data/ecommerce.duckdb")
    print("=" * 50)

if __name__ == "__main__":
    run_pipeline()