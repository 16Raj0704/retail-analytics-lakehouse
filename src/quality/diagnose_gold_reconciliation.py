
from pathlib import Path
import duckdb

BASE_DIR = Path(__file__).resolve().parents[2]

FACT_ITEMS = BASE_DIR / "data/gold/facts/fact_order_items.parquet"
DIM_CUSTOMERS = BASE_DIR / "data/gold/dimensions/dim_customers.parquet"
SILVER_ORDERS = BASE_DIR / "data/silver/orders.parquet"

con = duckdb.connect()
con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

fact = FACT_ITEMS.as_posix()
customers = DIM_CUSTOMERS.as_posix()
orders = SILVER_ORDERS.as_posix()


def run_check(title, sql):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)

    result = con.execute(sql)
    columns = [desc[0] for desc in result.description]

    print(" | ".join(columns))
    print("-" * 70)

    for row in result.fetchall():
        print(" | ".join(str(value) for value in row))


# 1. Find Silver orders without any Gold item record.

run_check(
    "1. SILVER ORDERS WITHOUT GOLD ORDER ITEMS",
    f"""
    SELECT
        o.order_status,
        COUNT(*) AS orders_without_items
    FROM read_parquet('{orders}') o
    LEFT JOIN (
        SELECT DISTINCT order_id
        FROM read_parquet('{fact}')
    ) f
        ON o.order_id = f.order_id
    WHERE f.order_id IS NULL
    GROUP BY o.order_status
    ORDER BY orders_without_items DESC
    """
)


# 2. Check whether Gold has order IDs missing from Silver.

run_check(
    "2. GOLD ORDERS NOT FOUND IN SILVER",
    f"""
    SELECT COUNT(DISTINCT f.order_id) AS unmatched_gold_orders
    FROM read_parquet('{fact}') f
    LEFT JOIN read_parquet('{orders}') o
        ON f.order_id = o.order_id
    WHERE o.order_id IS NULL
    """
)


# 3. Compare customer counts.

run_check(
    "3. CUSTOMER COVERAGE",
    f"""
    WITH represented_customers AS (
        SELECT DISTINCT d.customer_unique_id
        FROM read_parquet('{fact}') f
        JOIN read_parquet('{customers}') d
            ON f.customer_id = d.customer_id
    )

    SELECT
        COUNT(DISTINCT d.customer_unique_id)
            AS dimension_unique_customers,

        COUNT(DISTINCT r.customer_unique_id)
            AS customers_with_gold_orders,

        COUNT(DISTINCT CASE
            WHEN r.customer_unique_id IS NULL
            THEN d.customer_unique_id
        END) AS unique_customers_without_gold_orders

    FROM read_parquet('{customers}') d
    LEFT JOIN represented_customers r
        ON d.customer_unique_id = r.customer_unique_id
    """
)


# 4. Inspect customer dimension rows without Gold item records.

run_check(
    "4. CUSTOMER DIMENSION ROWS WITHOUT GOLD ITEM RECORDS",
    f"""
    SELECT
        COUNT(*) AS customer_dimension_rows_without_gold_orders,
        COUNT(DISTINCT d.customer_unique_id)
            AS distinct_customers_without_gold_orders
    FROM read_parquet('{customers}') d
    LEFT JOIN (
        SELECT DISTINCT customer_id
        FROM read_parquet('{fact}')
    ) f
        ON d.customer_id = f.customer_id
    WHERE f.customer_id IS NULL
    """
)


# 5. Verify customer IDs in Gold are all present in dimension.

run_check(
    "5. GOLD CUSTOMER IDs NOT FOUND IN DIMENSION",
    f"""
    SELECT COUNT(DISTINCT f.customer_id)
        AS unmatched_customer_ids
    FROM read_parquet('{fact}') f
    LEFT JOIN read_parquet('{customers}') d
        ON f.customer_id = d.customer_id
    WHERE d.customer_id IS NULL
    """
)


con.close()

print("\nDIAGNOSTICS COMPLETED.")
