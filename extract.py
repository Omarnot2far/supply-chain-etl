# extract.py
# PURPOSE: Download the raw dataset from the internet and save it to data/raw/
# This is the E (Extract) step of ETL.

import os          # os lets us create folders and work with file paths
import requests    # requests lets us download files from URLs (like a browser, but in code)

# --- Define where files will be saved ---
# os.path.join builds a file path correctly on any OS (Windows uses \, Mac uses /)
RAW_DIR = os.path.join("data", "raw")

def create_folders():
    """Make sure our data folders exist before we try to save files into them."""
    # exist_ok=True means: don't crash if the folder already exists
    os.makedirs(RAW_DIR, exist_ok=True)
    print("✓ Folders ready")

def download_file(url, filename):
    """
    Download one file from a URL and save it locally.
    
    url      = the web address of the file
    filename = what to call it when we save it
    """
    # Build the full save path, e.g. data/raw/orders.csv
    save_path = os.path.join(RAW_DIR, filename)

    # Don't re-download if we already have the file — saves time
    if os.path.exists(save_path):
        print(f"  Already exists, skipping: {filename}")
        return save_path

    print(f"  Downloading {filename}...")
    
    # requests.get() sends an HTTP GET request — same as typing a URL in your browser
    response = requests.get(url, timeout=30)
    
    # raise_for_status() crashes with a clear error if the download failed (e.g. 404)
    response.raise_for_status()

    # Open the file in write-binary mode ("wb") and save the downloaded content
    with open(save_path, "wb") as f:
        f.write(response.content)

    print(f"  ✓ Saved: {filename}")
    return save_path

def extract():
    """Main extract function — downloads all the files we need."""
    create_folders()

    # The Brazilian E-Commerce dataset is publicly hosted on GitHub
    # It has orders, products, sellers, customers, and reviews — perfect supply chain data
    base_url = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets"

    files_to_download = {
        # "local filename": "URL path"
        "orders.csv":          f"{base_url}/olist_orders_dataset.csv",
        "order_items.csv":     f"{base_url}/olist_order_items_dataset.csv",
        "products.csv":        f"{base_url}/olist_products_dataset.csv",
        "customers.csv":       f"{base_url}/olist_customers_dataset.csv",
        "sellers.csv":         f"{base_url}/olist_sellers_dataset.csv",
        "order_reviews.csv":   f"{base_url}/olist_order_reviews_dataset.csv",
    }

    # Loop through each file and download it
    # .items() gives us both the key (filename) and value (url) at the same time
    for filename, url in files_to_download.items():
        download_file(url, filename)

    print("\n✓ Extract complete — all files saved to data/raw/")

# This block only runs when you execute THIS file directly (python extract.py)
# It does NOT run when another file imports extract.py — this is a Python best practice
if __name__ == "__main__":
    extract()