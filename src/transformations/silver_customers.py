
import os
import duckdb

BRONZE_PATH = "data/bronze/olist_customers_dataset.parquet"
SILVER_DIR = "data/silver"
OUTPUT_PATH = os.path.join(
    SILVER_DIR,
    "customers.parquet"
)

os.makedirs(SILVER_DIR, exist_ok=True)

con = duckdb.connect(":memory:")

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

bronze = os.path.abspath(BRONZE_PATH).replace("\\", "/")
output = os.path.abspath(OUTPUT_PATH).replace("\\", "/")

bronze = bronze.replace("'", "''")
output = output.replace("'", "''")

print("=" * 55)
print("SILVER CUSTOMERS TRANSFORMATION")
print("=" * 55)

# 1. Read Bronze data
# 2. Standardize column names
# 3. Convert ZIP code prefix into a string
# 4. Remove leading/trailing spaces from text columns
# 5. Preserve source metadata

query = f"""
    SELECT
        TRIM(customer_id) AS customer_id,

        TRIM(customer_unique_id) AS customer_unique_id,

        CAST(
            customer_zip_code_prefix AS VARCHAR
        ) AS customer_zip_code_prefix,

        LOWER(TRIM(customer_city)) AS customer_city,

        UPPER(TRIM(customer_state)) AS customer_state,

        ingestion_timestamp,
        source_file

    FROM read_parquet('{bronze}')
"""

# Write Silver output
con.execute(f"""
    COPY ({query})
    TO '{output}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# Validate output
result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT customer_id) AS unique_customers,
        COUNT(*) - COUNT(customer_id) AS null_customer_ids
    FROM read_parquet('{output}')
""").fetchone()

print("\nSILVER TRANSFORMATION COMPLETED")

print("Total rows:", result[0])
print("Unique customer IDs:", result[1])
print("Null customer IDs:", result[2])

print("\nOutput:", OUTPUT_PATH)

con.close()