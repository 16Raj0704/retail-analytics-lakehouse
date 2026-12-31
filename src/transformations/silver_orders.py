
import os
import duckdb

BRONZE_PATH = "data/bronze/olist_orders_dataset.parquet"
SILVER_DIR = "data/silver"
OUTPUT_PATH = os.path.join(SILVER_DIR, "orders.parquet")

os.makedirs(SILVER_DIR, exist_ok=True)

con = duckdb.connect(":memory:")

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

bronze = os.path.abspath(BRONZE_PATH).replace("\\", "/")
output = os.path.abspath(OUTPUT_PATH).replace("\\", "/")

bronze = bronze.replace("'", "''")
output = output.replace("'", "''")

print("=" * 55)
print("SILVER ORDERS TRANSFORMATION")
print("=" * 55)

query = f"""
    SELECT
        TRIM(order_id) AS order_id,

        TRIM(customer_id) AS customer_id,

        LOWER(TRIM(order_status)) AS order_status,

        TRY_CAST(
            order_purchase_timestamp AS TIMESTAMP
        ) AS order_purchase_timestamp,

        TRY_CAST(
            order_approved_at AS TIMESTAMP
        ) AS order_approved_at,

        TRY_CAST(
            order_delivered_carrier_date AS TIMESTAMP
        ) AS order_delivered_carrier_date,

        TRY_CAST(
            order_delivered_customer_date AS TIMESTAMP
        ) AS order_delivered_customer_date,

        TRY_CAST(
            order_estimated_delivery_date AS TIMESTAMP
        ) AS order_estimated_delivery_date,

        ingestion_timestamp,
        source_file

    FROM read_parquet('{bronze}')
"""

con.execute(f"""
    COPY ({query})
    TO '{output}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# --------------------------------------------------
# VALIDATION
# --------------------------------------------------

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT order_id) AS unique_orders,

        COUNT(*) - COUNT(order_id) AS null_order_ids,

        COUNT(*) - COUNT(order_purchase_timestamp)
            AS null_purchase_timestamps,

        COUNT(*) - COUNT(order_approved_at)
            AS null_approval_timestamps,

        COUNT(*) - COUNT(order_delivered_customer_date)
            AS null_delivery_timestamps

    FROM read_parquet('{output}')
""").fetchone()

print("\nSILVER TRANSFORMATION COMPLETED")

print("Total rows:", result[0])
print("Unique orders:", result[1])
print("Null order IDs:", result[2])
print("Null purchase timestamps:", result[3])
print("Null approval timestamps:", result[4])
print("Null customer delivery timestamps:", result[5])

print("\nORDER STATUS DISTRIBUTION")

status_results = con.execute(f"""
    SELECT
        order_status,
        COUNT(*) AS total_orders

    FROM read_parquet('{output}')

    GROUP BY order_status
    ORDER BY total_orders DESC
""").fetchall()

for status, count in status_results:
    print(status, ":", count)

print("\nOutput:", OUTPUT_PATH)

con.close()