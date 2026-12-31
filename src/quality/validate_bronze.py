
import os
import duckdb

BRONZE_DIR = "data/bronze"

con = duckdb.connect(":memory:")

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

expected_counts = {
    "olist_customers_dataset.parquet": 99441,
    "olist_geolocation_dataset.parquet": 1000163,
    "olist_orders_dataset.parquet": 99441,
    "olist_order_items_dataset.parquet": 112650,
    "olist_order_payments_dataset.parquet": 103886,
    "olist_order_reviews_dataset.parquet": 99224,
    "olist_products_dataset.parquet": 32951,
    "olist_sellers_dataset.parquet": 3095,
    "product_category_name_translation.parquet": 71,
}

print("=" * 60)
print("BRONZE VALIDATION")
print("=" * 60)

passed = 0
failed = 0

for filename, expected in expected_counts.items():

    path = os.path.abspath(
        os.path.join(BRONZE_DIR, filename)
    ).replace("\\", "/")

    if not os.path.exists(path):
        print(f"FAIL: {filename} - File not found")
        failed += 1
        continue

    safe_path = path.replace("'", "''")

    try:
        actual = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{safe_path}')"
        ).fetchone()[0]

        if actual == expected:
            print(f"PASS: {filename} - {actual} rows")
            passed += 1
        else:
            print(
                f"FAIL: {filename} - "
                f"Expected {expected}, got {actual}"
            )
            failed += 1

    except Exception as error:
        print(f"FAIL: {filename} - {error}")
        failed += 1

print("\n" + "=" * 60)
print("PASSED:", passed)
print("FAILED:", failed)
print("=" * 60)

con.close()
