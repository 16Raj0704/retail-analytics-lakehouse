
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[3]

SILVER = BASE_DIR / "data" / "silver"
GOLD = BASE_DIR / "data" / "gold"
FACTS = GOLD / "facts"

FACTS.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

def silver(name):
    return (SILVER / name).as_posix()

def output(name):
    return (FACTS / name).as_posix()

def gold_dimension(name):
    return (GOLD / "dimensions" / name).as_posix()

print("=" * 65)
print("GOLD LAYER - FACT TABLES")
print("=" * 65)

# ==========================================================
# 1. FACT ORDER ITEMS
# Grain: One row per order item
# ==========================================================

print("\n1. BUILDING FACT_ORDER_ITEMS")

con.execute(f"""
    COPY (
        SELECT
            oi.order_id,
            oi.order_item_id,

            o.customer_id,
            oi.product_id,
            oi.seller_id,

            CAST(
                STRFTIME(
                    CAST(o.order_purchase_timestamp AS DATE),
                    '%Y%m%d'
                ) AS INTEGER
            ) AS purchase_date_key,

            o.order_status,
            o.order_purchase_timestamp,

            oi.shipping_limit_date,

            o.order_approved_at,
            o.order_delivered_carrier_date,
            o.order_delivered_customer_date,
            o.order_estimated_delivery_date,

            oi.price,
            oi.freight_value,

            oi.price + oi.freight_value
                AS item_total_with_freight,

            CASE
                WHEN o.order_delivered_customer_date IS NOT NULL
                THEN DATE_DIFF(
                    'day',
                    CAST(o.order_purchase_timestamp AS DATE),
                    CAST(o.order_delivered_customer_date AS DATE)
                )
                ELSE NULL
            END AS days_to_deliver

        FROM read_parquet('{silver("order_items.parquet")}') oi

        INNER JOIN read_parquet('{silver("orders.parquet")}') o
            ON oi.order_id = o.order_id

        INNER JOIN read_parquet('{gold_dimension("dim_customers.parquet")}') dc
            ON o.customer_id = dc.customer_id

        INNER JOIN read_parquet('{gold_dimension("dim_products.parquet")}') dp
            ON oi.product_id = dp.product_id

        INNER JOIN read_parquet('{gold_dimension("dim_sellers.parquet")}') ds
            ON oi.seller_id = ds.seller_id

    )
    TO '{output("fact_order_items.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

print("Fact order items created.")

# ==========================================================
# 2. FACT PAYMENTS
# Grain: One row per order payment sequence
# ==========================================================

print("\n2. BUILDING FACT_PAYMENTS")

con.execute(f"""
    COPY (
        SELECT
            pay.order_id,
            pay.payment_sequential,

            o.customer_id,

            CAST(
                STRFTIME(
                    CAST(o.order_purchase_timestamp AS DATE),
                    '%Y%m%d'
                ) AS INTEGER
            ) AS purchase_date_key,

            o.order_status,
            o.order_purchase_timestamp,

            pay.payment_type,
            pay.payment_installments,
            pay.payment_value

        FROM read_parquet('{silver("order_payments.parquet")}') pay

        INNER JOIN read_parquet('{silver("orders.parquet")}') o
            ON pay.order_id = o.order_id

        INNER JOIN read_parquet('{gold_dimension("dim_customers.parquet")}') dc
            ON o.customer_id = dc.customer_id

    )
    TO '{output("fact_payments.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

print("Fact payments created.")

# ==========================================================
# 3. FACT TABLE VALIDATION
# ==========================================================

print("\n3. FACT TABLE VALIDATION")
print("-" * 65)

# Order items
items = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT (order_id, order_item_id))
            AS unique_order_items,

        COUNT(*) FILTER (
            WHERE order_id IS NULL
               OR customer_id IS NULL
               OR product_id IS NULL
               OR seller_id IS NULL
               OR purchase_date_key IS NULL
        ) AS null_foreign_keys,

        SUM(price) AS total_product_revenue,
        SUM(freight_value) AS total_freight,
        SUM(item_total_with_freight) AS total_with_freight

    FROM read_parquet('{output("fact_order_items.parquet")}')
""").fetchone()

print("\nFACT_ORDER_ITEMS")
print(f"Total rows: {items[0]:,}")
print(f"Unique order items: {items[1]:,}")
print(f"Rows with null keys: {items[2]:,}")
print(f"Product revenue: R$ {items[3]:,.2f}")
print(f"Total freight: R$ {items[4]:,.2f}")
print(f"Revenue + freight: R$ {items[5]:,.2f}")

# Payments
payments = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT (order_id, payment_sequential))
            AS unique_payment_records,

        COUNT(*) FILTER (
            WHERE order_id IS NULL
               OR customer_id IS NULL
               OR purchase_date_key IS NULL
        ) AS null_foreign_keys,

        SUM(payment_value) AS total_payment_value

    FROM read_parquet('{output("fact_payments.parquet")}')
""").fetchone()

print("\nFACT_PAYMENTS")
print(f"Total rows: {payments[0]:,}")
print(f"Unique payment records: {payments[1]:,}")
print(f"Rows with null keys: {payments[2]:,}")
print(f"Total payment value: R$ {payments[3]:,.2f}")

# ==========================================================
# 4. SOURCE-TO-FACT RECONCILIATION
# ==========================================================

print("\n4. SOURCE-TO-FACT RECONCILIATION")
print("-" * 65)

source_items = con.execute(f"""
    SELECT COUNT(*), SUM(price), SUM(freight_value)
    FROM read_parquet('{silver("order_items.parquet")}')
""").fetchone()

source_payments = con.execute(f"""
    SELECT COUNT(*), SUM(payment_value)
    FROM read_parquet('{silver("order_payments.parquet")}')
""").fetchone()

print("\nOrder Items")
print(f"Source rows: {source_items[0]:,}")
print(f"Fact rows:   {items[0]:,}")
print(f"Source price total: R$ {source_items[1]:,.2f}")
print(f"Fact price total:   R$ {items[3]:,.2f}")
print(f"Source freight: R$ {source_items[2]:,.2f}")
print(f"Fact freight:   R$ {items[4]:,.2f}")

print("\nPayments")
print(f"Source rows: {source_payments[0]:,}")
print(f"Fact rows:   {payments[0]:,}")
print(f"Source payment total: R$ {source_payments[1]:,.2f}")
print(f"Fact payment total:   R$ {payments[3]:,.2f}")

print("\n" + "=" * 65)
print("GOLD FACT TABLE BUILD COMPLETED")
print("=" * 65)

print("\nOutput files:")
print(output("fact_order_items.parquet"))
print(output("fact_payments.parquet"))

con.close()
