
import os
import duckdb

BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"

os.makedirs(SILVER_DIR, exist_ok=True)

con = duckdb.connect(":memory:")

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")


def get_path(directory, filename):
    return os.path.abspath(
        os.path.join(directory, filename)
    ).replace("\\", "/").replace("'", "''")


# ==================================================
# 1. ORDER ITEMS TRANSFORMATION
# ==================================================

print("\n" + "=" * 55)
print("SILVER ORDER ITEMS TRANSFORMATION")
print("=" * 55)

items_input = get_path(
    BRONZE_DIR,
    "olist_order_items_dataset.parquet"
)

items_output = get_path(
    SILVER_DIR,
    "order_items.parquet"
)

items_query = f"""
    SELECT
        TRIM(order_id) AS order_id,

        TRY_CAST(order_item_id AS INTEGER)
            AS order_item_id,

        TRIM(product_id) AS product_id,

        TRIM(seller_id) AS seller_id,

        TRY_CAST(shipping_limit_date AS TIMESTAMP)
            AS shipping_limit_date,

        TRY_CAST(price AS DECIMAL(12, 2))
            AS price,

        TRY_CAST(freight_value AS DECIMAL(12, 2))
            AS freight_value,

        ingestion_timestamp,
        source_file

    FROM read_parquet('{items_input}')
"""

con.execute(f"""
    COPY ({items_query})
    TO '{items_output}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

items_validation = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT (order_id, order_item_id))
            AS unique_item_keys,

        COUNT(*) - COUNT(order_id)
            AS null_order_ids,

        COUNT(*) - COUNT(price)
            AS null_prices,

        COUNT(*) - COUNT(freight_value)
            AS null_freight,

        COUNT(*) FILTER (WHERE price < 0)
            AS negative_prices,

        COUNT(*) FILTER (WHERE freight_value < 0)
            AS negative_freight

    FROM read_parquet('{items_output}')
""").fetchone()

print("\nORDER ITEMS VALIDATION")
print("Total rows:", items_validation[0])
print("Unique composite keys:", items_validation[1])
print("Null order IDs:", items_validation[2])
print("Null prices:", items_validation[3])
print("Null freight values:", items_validation[4])
print("Negative prices:", items_validation[5])
print("Negative freight:", items_validation[6])


# ==================================================
# 2. PAYMENTS TRANSFORMATION
# ==================================================

print("\n" + "=" * 55)
print("SILVER PAYMENTS TRANSFORMATION")
print("=" * 55)

payments_input = get_path(
    BRONZE_DIR,
    "olist_order_payments_dataset.parquet"
)

payments_output = get_path(
    SILVER_DIR,
    "order_payments.parquet"
)

payments_query = f"""
    SELECT
        TRIM(order_id) AS order_id,

        TRY_CAST(payment_sequential AS INTEGER)
            AS payment_sequential,

        LOWER(TRIM(payment_type))
            AS payment_type,

        TRY_CAST(payment_installments AS INTEGER)
            AS payment_installments,

        TRY_CAST(payment_value AS DECIMAL(12, 2))
            AS payment_value,

        ingestion_timestamp,
        source_file

    FROM read_parquet('{payments_input}')
"""

con.execute(f"""
    COPY ({payments_query})
    TO '{payments_output}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

payments_validation = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT (order_id, payment_sequential))
            AS unique_payment_keys,

        COUNT(*) - COUNT(order_id)
            AS null_order_ids,

        COUNT(*) - COUNT(payment_value)
            AS null_payment_values,

        COUNT(*) FILTER (WHERE payment_value < 0)
            AS negative_payment_values

    FROM read_parquet('{payments_output}')
""").fetchone()

print("\nPAYMENTS VALIDATION")
print("Total rows:", payments_validation[0])
print("Unique composite keys:", payments_validation[1])
print("Null order IDs:", payments_validation[2])
print("Null payment values:", payments_validation[3])
print("Negative payment values:", payments_validation[4])


# ==================================================
# 3. PAYMENT TYPE DISTRIBUTION
# ==================================================

print("\nPAYMENT TYPE DISTRIBUTION")

payment_types = con.execute(f"""
    SELECT
        payment_type,
        COUNT(*) AS transactions,
        SUM(payment_value) AS total_value

    FROM read_parquet('{payments_output}')

    GROUP BY payment_type
    ORDER BY transactions DESC
""").fetchall()

for payment_type, transactions, total_value in payment_types:
    print(
        payment_type,
        "| Transactions:", transactions,
        "| Total value:", total_value
    )


print("\n" + "=" * 55)
print("SILVER TRANSACTIONS TRANSFORMATION COMPLETED")
print("=" * 55)

con.close()
