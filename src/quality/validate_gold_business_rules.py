
from pathlib import Path
import duckdb


# ---------------------------------------------------------
# PROJECT CONFIGURATION
# ---------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

GOLD_FACTS = BASE_DIR / "data" / "gold" / "facts"
GOLD_DIMENSIONS = BASE_DIR / "data" / "gold" / "dimensions"
SILVER_DIR = BASE_DIR / "data" / "silver"

FACT_ITEMS = GOLD_FACTS / "fact_order_items.parquet"
FACT_PAYMENTS = GOLD_FACTS / "fact_payments.parquet"

DIM_CUSTOMERS = GOLD_DIMENSIONS / "dim_customers.parquet"
DIM_SELLERS = GOLD_DIMENSIONS / "dim_sellers.parquet"

SILVER_ORDERS = SILVER_DIR / "orders.parquet"
SILVER_ITEMS = SILVER_DIR / "order_items.parquet"
SILVER_PAYMENTS = SILVER_DIR / "order_payments.parquet"


# ---------------------------------------------------------
# DUCKDB CONFIGURATION
# ---------------------------------------------------------

TEMP_DIR = BASE_DIR / "data" / "gold" / "temp"
TEMP_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")
con.execute(f"SET temp_directory = '{TEMP_DIR.as_posix()}'")


# ---------------------------------------------------------
# VALIDATION FRAMEWORK
# ---------------------------------------------------------

total_checks = 0
passed_checks = 0
failed_checks = 0


def validate(check_name, condition, details=""):
    global total_checks, passed_checks, failed_checks

    total_checks += 1

    if condition:
        passed_checks += 1
        status = "PASS"
    else:
        failed_checks += 1
        status = "FAIL"

    print(f"[{status}] {check_name}")

    if details:
        print(f"       {details}")


def scalar(sql):
    return con.execute(sql).fetchone()[0]


def close_to(a, b, tolerance=0.01):
    return abs(float(a or 0) - float(b or 0)) <= tolerance


# ---------------------------------------------------------
# CHECK FILE AVAILABILITY
# ---------------------------------------------------------

print("=" * 65)
print("GOLD BUSINESS RULE VALIDATION")
print("=" * 65)

required_files = [
    FACT_ITEMS,
    FACT_PAYMENTS,
    DIM_CUSTOMERS,
    DIM_SELLERS,
    SILVER_ORDERS,
    SILVER_ITEMS,
    SILVER_PAYMENTS,
]

missing_files = [str(p) for p in required_files if not p.exists()]

if missing_files:
    raise FileNotFoundError(
        "Required files are missing:\n" + "\n".join(missing_files)
    )

print("All required Parquet files are available.\n")


# ---------------------------------------------------------
# 1. REVENUE RECONCILIATION
# ---------------------------------------------------------

print("\n1. REVENUE RECONCILIATION")
print("-" * 65)

gold_product_revenue = scalar(f"""
    SELECT SUM(price)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
""")

silver_product_revenue = scalar(f"""
    SELECT SUM(price)
    FROM read_parquet('{SILVER_ITEMS.as_posix()}')
""")

gold_freight_revenue = scalar(f"""
    SELECT SUM(freight_value)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
""")

silver_freight_revenue = scalar(f"""
    SELECT SUM(freight_value)
    FROM read_parquet('{SILVER_ITEMS.as_posix()}')
""")

validate(
    "Gold product revenue matches Silver",
    close_to(gold_product_revenue, silver_product_revenue),
    f"Gold={gold_product_revenue:.2f}, Silver={silver_product_revenue:.2f}"
)

validate(
    "Gold freight revenue matches Silver",
    close_to(gold_freight_revenue, silver_freight_revenue),
    f"Gold={gold_freight_revenue:.2f}, Silver={silver_freight_revenue:.2f}"
)

invalid_item_totals = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
    WHERE ABS(item_total_with_freight - (price + freight_value)) > 0.01
""")

validate(
    "Item total equals product price plus freight",
    invalid_item_totals == 0,
    f"Invalid records={invalid_item_totals}"
)


# ---------------------------------------------------------
# 2. ORDER AND FACT GRAIN VALIDATION
# ---------------------------------------------------------

print("\n2. ORDER AND FACT GRAIN")
print("-" * 65)

gold_item_rows = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
""")

silver_item_rows = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{SILVER_ITEMS.as_posix()}')
""")

validate(
    "Gold item row count matches Silver",
    gold_item_rows == silver_item_rows,
    f"Gold={gold_item_rows}, Silver={silver_item_rows}"
)

duplicate_item_keys = scalar(f"""
    SELECT COUNT(*)
    FROM (
        SELECT order_id, order_item_id
        FROM read_parquet('{FACT_ITEMS.as_posix()}')
        GROUP BY order_id, order_item_id
        HAVING COUNT(*) > 1
    ) duplicates
""")

validate(
    "Fact order item grain is unique",
    duplicate_item_keys == 0,
    f"Duplicate keys={duplicate_item_keys}"
)


# Gold item facts contain only orders with at least one item.

gold_orders = scalar(f"""
    SELECT COUNT(DISTINCT order_id)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
""")

silver_orders = scalar(f"""
    SELECT COUNT(DISTINCT order_id)
    FROM read_parquet('{SILVER_ORDERS.as_posix()}')
""")

silver_orders_without_items = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{SILVER_ORDERS.as_posix()}') o
    LEFT JOIN (
        SELECT DISTINCT order_id
        FROM read_parquet('{FACT_ITEMS.as_posix()}')
    ) f
        ON o.order_id = f.order_id
    WHERE f.order_id IS NULL
""")

unmatched_gold_orders = scalar(f"""
    SELECT COUNT(DISTINCT f.order_id)
    FROM read_parquet('{FACT_ITEMS.as_posix()}') f
    LEFT JOIN read_parquet('{SILVER_ORDERS.as_posix()}') o
        ON f.order_id = o.order_id
    WHERE o.order_id IS NULL
""")

validate(
    "Gold orders plus Silver orders without items reconcile",
    gold_orders + silver_orders_without_items == silver_orders,
    f"Gold={gold_orders}, Without items={silver_orders_without_items}, "
    f"Silver={silver_orders}"
)

validate(
    "All Gold orders exist in Silver",
    unmatched_gold_orders == 0,
    f"Unmatched Gold orders={unmatched_gold_orders}"
)



# ---------------------------------------------------------
# 3. PAYMENT RECONCILIATION
# ---------------------------------------------------------

print("\n3. PAYMENT RECONCILIATION")
print("-" * 65)

gold_payment_rows = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_PAYMENTS.as_posix()}')
""")

silver_payment_rows = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{SILVER_PAYMENTS.as_posix()}')
""")

gold_payment_total = scalar(f"""
    SELECT SUM(payment_value)
    FROM read_parquet('{FACT_PAYMENTS.as_posix()}')
""")

silver_payment_total = scalar(f"""
    SELECT SUM(payment_value)
    FROM read_parquet('{SILVER_PAYMENTS.as_posix()}')
""")

validate(
    "Gold payment row count matches Silver",
    gold_payment_rows == silver_payment_rows,
    f"Gold={gold_payment_rows}, Silver={silver_payment_rows}"
)

validate(
    "Gold payment value matches Silver",
    close_to(gold_payment_total, silver_payment_total),
    f"Gold={gold_payment_total:.2f}, Silver={silver_payment_total:.2f}"
)


# ---------------------------------------------------------
# 4. CUSTOMER ACQUISITION BUSINESS RULES
# ---------------------------------------------------------

print("\n4. CUSTOMER ACQUISITION")
print("-" * 65)

customer_month_checks = con.execute(f"""
    WITH order_customer AS (
        SELECT
            fi.order_id,
            dc.customer_unique_id,
            DATE_TRUNC(
                'month',
                MIN(fi.order_purchase_timestamp)
            ) AS purchase_month
        FROM read_parquet('{FACT_ITEMS.as_posix()}') fi
        JOIN read_parquet('{DIM_CUSTOMERS.as_posix()}') dc
            ON fi.customer_id = dc.customer_id
        GROUP BY
            fi.order_id,
            dc.customer_unique_id
    ),

    first_purchase AS (
        SELECT
            customer_unique_id,
            MIN(purchase_month) AS first_purchase_month
        FROM order_customer
        GROUP BY customer_unique_id
    ),

    monthly_activity AS (
        SELECT
            oc.purchase_month,
            COUNT(DISTINCT oc.order_id) AS monthly_orders,
            COUNT(DISTINCT oc.customer_unique_id)
                AS active_customers,

            COUNT(DISTINCT CASE
                WHEN fp.first_purchase_month = oc.purchase_month
                THEN oc.customer_unique_id
            END) AS new_customers

        FROM order_customer oc
        JOIN first_purchase fp
            ON oc.customer_unique_id = fp.customer_unique_id
        GROUP BY oc.purchase_month
    )

    SELECT
        COUNT(*) AS months_checked,

        SUM(CASE
            WHEN new_customers > active_customers
            THEN 1 ELSE 0
        END) AS invalid_new_customer_counts,

        SUM(CASE
            WHEN active_customers - new_customers < 0
            THEN 1 ELSE 0
        END) AS invalid_returning_customer_counts,

        SUM(CASE
            WHEN monthly_orders < active_customers
            THEN 1 ELSE 0
        END) AS invalid_order_customer_counts,

        SUM(active_customers) AS total_monthly_customer_activity,
        SUM(new_customers) AS total_first_observed_customers

    FROM monthly_activity
""").fetchone()

(
    months_checked,
    invalid_new,
    invalid_returning,
    invalid_orders,
    monthly_activity_total,
    first_observed_total
) = customer_month_checks

validate(
    "New customers do not exceed active customers",
    invalid_new == 0
)

validate(
    "Returning customer counts are non-negative",
    invalid_returning == 0
)

validate(
    "Monthly orders are at least active customer count",
    invalid_orders == 0
)


represented_customers = scalar(f"""
    SELECT COUNT(DISTINCT dc.customer_unique_id)
    FROM read_parquet('{FACT_ITEMS.as_posix()}') fi
    JOIN read_parquet('{DIM_CUSTOMERS.as_posix()}') dc
        ON fi.customer_id = dc.customer_id
    WHERE dc.customer_unique_id IS NOT NULL
""")

validate(
    "First observed customer count reconciles with Gold activity",
    first_observed_total == represented_customers,
    f"First observed={first_observed_total}, "
    f"Gold represented customers={represented_customers}"
)


# ---------------------------------------------------------
# 5. SELLER REVENUE AND DELIVERY VALIDATION
# ---------------------------------------------------------

print("\n5. SELLER PERFORMANCE")
print("-" * 65)

seller_revenue = scalar(f"""
    SELECT SUM(seller_revenue)
    FROM (
        SELECT seller_id, SUM(price) AS seller_revenue
        FROM read_parquet('{FACT_ITEMS.as_posix()}')
        GROUP BY seller_id
    )
""")

validate(
    "Seller revenue reconciles to product revenue",
    close_to(seller_revenue, gold_product_revenue),
    f"Seller total={seller_revenue:.2f}, Product total={gold_product_revenue:.2f}"
)

seller_delivery = con.execute(f"""
    WITH seller_order AS (
        SELECT
            seller_id,
            order_id,
            MAX(order_delivered_customer_date)
                AS delivered_date,
            MAX(order_estimated_delivery_date)
                AS estimated_date
        FROM read_parquet('{FACT_ITEMS.as_posix()}')
        GROUP BY seller_id, order_id
    )

    SELECT
        COUNT(*) AS seller_orders,
        COUNT(*) FILTER (
            WHERE delivered_date IS NOT NULL
              AND estimated_date IS NOT NULL
        ) AS orders_with_estimate,
        COUNT(*) FILTER (
            WHERE delivered_date IS NOT NULL
              AND estimated_date IS NOT NULL
              AND delivered_date > estimated_date
        ) AS late_orders
    FROM seller_order
""").fetchone()

seller_order_count, seller_estimated_count, seller_late_count = seller_delivery

validate(
    "Seller late orders do not exceed eligible orders",
    seller_late_count <= seller_estimated_count,
    f"Late={seller_late_count}, Eligible={seller_estimated_count}"
)

validate(
    "Seller eligible orders do not exceed seller orders",
    seller_estimated_count <= seller_order_count
)


# ---------------------------------------------------------
# 6. FACT VALUE SANITY CHECKS
# ---------------------------------------------------------

print("\n6. FACT VALUE SANITY CHECKS")
print("-" * 65)

negative_prices = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
    WHERE price < 0
""")

negative_freight = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_ITEMS.as_posix()}')
    WHERE freight_value < 0
""")

negative_payments = scalar(f"""
    SELECT COUNT(*)
    FROM read_parquet('{FACT_PAYMENTS.as_posix()}')
    WHERE payment_value < 0
""")

validate(
    "No negative product prices",
    negative_prices == 0,
    f"Negative prices={negative_prices}"
)

validate(
    "No negative freight values",
    negative_freight == 0,
    f"Negative freight={negative_freight}"
)

validate(
    "No negative payment values",
    negative_payments == 0,
    f"Negative payments={negative_payments}"
)


# ---------------------------------------------------------
# FINAL REPORT
# ---------------------------------------------------------

print("\n" + "=" * 65)
print("GOLD BUSINESS RULE VALIDATION SUMMARY")
print("=" * 65)

print(f"Total checks : {total_checks}")
print(f"Passed       : {passed_checks}")
print(f"Failed       : {failed_checks}")

if failed_checks == 0:
    print("\nALL BUSINESS RULE CHECKS PASSED.")
else:
    print("\nBUSINESS RULE VALIDATION FAILED.")

print("=" * 65)

con.close()

if failed_checks > 0:
    raise SystemExit(1)
