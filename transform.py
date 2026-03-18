# transform.py
# PURPOSE: Load the raw CSVs, clean them, join them together, and compute KPIs
# This is the T (Transform) step of ETL — usually the most complex part.

import os
import pandas as pd    # pandas is the main Python library for working with tables of data

RAW_DIR       = os.path.join("data", "raw")
PROCESSED_DIR = os.path.join("data", "processed")

def load_raw_data():
    """Read all the raw CSV files into pandas DataFrames."""
    
    # A DataFrame is like a spreadsheet in memory — rows and columns you can query and modify
    # pd.read_csv() reads a CSV file and returns a DataFrame
    orders       = pd.read_csv(os.path.join(RAW_DIR, "orders.csv"))
    order_items  = pd.read_csv(os.path.join(RAW_DIR, "order_items.csv"))
    products     = pd.read_csv(os.path.join(RAW_DIR, "products.csv"))
    customers    = pd.read_csv(os.path.join(RAW_DIR, "customers.csv"))
    sellers      = pd.read_csv(os.path.join(RAW_DIR, "sellers.csv"))
    reviews      = pd.read_csv(os.path.join(RAW_DIR, "order_reviews.csv"))

    print(f"  Orders loaded:      {len(orders):,} rows")       # len() counts rows
    print(f"  Order items loaded: {len(order_items):,} rows")  # {:,} adds thousand separators
    print(f"  Products loaded:    {len(products):,} rows")

    # Return all DataFrames bundled in a dictionary so we can pass them around easily
    return {
        "orders":      orders,
        "order_items": order_items,
        "products":    products,
        "customers":   customers,
        "sellers":     sellers,
        "reviews":     reviews,
    }

def clean_orders(orders):
    """
    Clean the orders DataFrame:
    - Parse date columns (they come in as plain text strings)
    - Drop rows where critical fields are missing
    - Add a derived column for delivery time in days
    """

    # The date columns are stored as strings like "2017-10-02 10:56:33"
    # pd.to_datetime() converts them to proper datetime objects we can do maths on
    # errors="coerce" turns unparseable dates into NaT (Not a Time) instead of crashing
    date_cols = [
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for col in date_cols:
        orders[col] = pd.to_datetime(orders[col], errors="coerce")

    # Drop rows where the order status or purchase date is missing — we can't use them
    # subset= tells dropna which columns to check; inplace=True modifies the DataFrame directly
    orders.dropna(subset=["order_status", "order_purchase_timestamp"], inplace=True)

    # Create a new column: how many days did delivery actually take?
    # Subtracting two datetime columns gives a timedelta; .dt.days extracts the integer
    orders["delivery_days"] = (
        orders["order_delivered_customer_date"] - orders["order_purchase_timestamp"]
    ).dt.days

    # Add a boolean column: was the order delivered on time?
    # (True/False comparison between two datetime columns)
    orders["delivered_on_time"] = (
        orders["order_delivered_customer_date"] <= orders["order_estimated_delivery_date"]
    )

    print(f"  ✓ Orders cleaned: {len(orders):,} rows remaining")
    return orders

def build_order_fact(data):
    """
    Join orders + order_items + products + customers into one wide fact table.
    A fact table is the central table in a data warehouse — it holds measurable events.
    Every row = one order line item, with all context attached.
    """
    orders      = data["orders"]
    order_items = data["order_items"]
    products    = data["products"]
    customers   = data["customers"]

    # pd.merge() is like SQL JOIN
    # on=        the column(s) to join on (must exist in both DataFrames)
    # how=       "inner" keeps only rows that match in BOTH tables (like SQL INNER JOIN)
    #            "left"  keeps all rows from the left table (like SQL LEFT JOIN)

    # Step 1: join orders onto order_items (one order can have many items)
    fact = pd.merge(order_items, orders, on="order_id", how="left")

    # Step 2: join product info (name, category, weight)
    fact = pd.merge(fact, products[["product_id", "product_category_name", "product_weight_g"]],
                    on="product_id", how="left")

    # Step 3: join customer location
    fact = pd.merge(fact, customers[["customer_id", "customer_city", "customer_state"]],
                    on="customer_id", how="left")

    # Rename a column to something clearer
    fact.rename(columns={"price": "item_price"}, inplace=True)

    print(f"  ✓ Fact table built: {len(fact):,} rows, {len(fact.columns)} columns")
    return fact

def build_kpi_summary(fact):
    """
    Aggregate the fact table into KPI metrics by product category.
    This is what analysts and dashboards actually read.
    """

    # .groupby() groups rows by a column — like SQL GROUP BY
    # .agg() applies multiple aggregation functions at once
    # The dictionary format is: "new_column_name": ("source_column", "aggregation_function")
    kpis = (
        fact.groupby("product_category_name")
        .agg(
            total_orders        = ("order_id",        "nunique"),   # count distinct order IDs
            total_revenue       = ("item_price",      "sum"),       # sum of all item prices
            avg_order_value     = ("item_price",      "mean"),      # average item price
            avg_delivery_days   = ("delivery_days",   "mean"),      # average delivery time
            on_time_rate        = ("delivered_on_time", "mean"),    # proportion True = on-time %
        )
        .reset_index()   # turns the groupby index back into a regular column
    )

    # Round decimal columns to 2 places so they look clean in reports
    kpis["total_revenue"]     = kpis["total_revenue"].round(2)
    kpis["avg_order_value"]   = kpis["avg_order_value"].round(2)
    kpis["avg_delivery_days"] = kpis["avg_delivery_days"].round(1)
    kpis["on_time_rate"]      = (kpis["on_time_rate"] * 100).round(1)  # convert to percentage

    # Sort by revenue descending so top categories appear first
    kpis.sort_values("total_revenue", ascending=False, inplace=True)

    print(f"  ✓ KPI summary built: {len(kpis)} product categories")
    return kpis

def save_processed(df, filename):
    """Save a cleaned DataFrame as a Parquet file."""
    
    # Parquet is a compressed columnar file format — much faster to read than CSV
    # It's the standard format in modern data engineering (used by Spark, BigQuery, etc.)
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    path = os.path.join(PROCESSED_DIR, filename)
    
    # index=False means don't write the row numbers (0,1,2...) as a column
    df.to_parquet(path, index=False)
    print(f"  ✓ Saved: {filename} ({len(df):,} rows)")
    return path

def transform():
    """Main transform function — runs all cleaning and aggregation steps."""
    print("Loading raw data...")
    data = load_raw_data()

    print("\nCleaning...")
    data["orders"] = clean_orders(data["orders"])

    print("\nBuilding fact table...")
    fact = build_order_fact(data)

    print("\nComputing KPIs...")
    kpis = build_kpi_summary(fact)

    print("\nSaving processed files...")
    save_processed(fact, "order_fact.parquet")
    save_processed(kpis, "category_kpis.parquet")

    print("\n✓ Transform complete")
    # Return the DataFrames so load.py can use them directly
    return fact, kpis

if __name__ == "__main__":
    transform()