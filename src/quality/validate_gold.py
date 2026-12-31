
import duckdb
from pathlib import Path

# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[2]

SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"

DIMENSIONS_DIR = GOLD_DIR / "dimensions"
FACTS_DIR = GOLD_DIR / "facts"

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")


# ============================================================
# VALIDATION FRAMEWORK
# ============================================================

total_checks = 0
passed_checks = 0
failed_checks = 0


def check(description, condition, details=""):
    global total_checks, passed_checks, failed_checks

    total_checks += 1

    if condition:
        passed_checks += 1
        status = "PASS"
    else:
        failed_checks += 1
        status = "FAIL"

    print(f"[{status}] {description}")

    if details:
        print(f"       {details}")


def parquet_path(folder, filename):
    return (folder / filename).as_posix()


def scalar(query):
    return con.execute(query).fetchone()[0]


# ============================================================
# REGISTER PARQUET FILES AS VIEWS
# ============================================================

print("\n" + "=" * 65)
print("GOLD LAYER - QUALITY VALIDATION")
print("=" * 65)

files = {
    "dim_customers": parquet_path(
        DIMENSIONS_DIR, "dim_customers.parquet"
    ),
    "dim_products": parquet_path(
        DIMENSIONS_DIR, "dim_products.parquet"
    ),
    "dim_sellers": parquet_path(
        DIMENSIONS_DIR, "dim_sellers.parquet"
    ),
    "dim_date": parquet_path(
        DIMENSIONS_DIR, "dim_date.parquet"
    ),
    "fact_order_items": parquet_path(
        FACTS_DIR, "fact_order_items.parquet"
    ),
    "fact_payments": parquet_path(
        FACTS_DIR, "fact_payments.parquet"
    ),
    "silver_order_items": parquet_path(
        SILVER_DIR, "order_items.parquet"
    ),
    "silver_order_payments": parquet_path(
        SILVER_DIR, "order_payments.parquet"
    ),
}

for view_name, file_path in files.items():
    if not Path(file_path).exists():
        raise FileNotFoundError(
            f"Required file not found: {file_path}"
        )

    con.execute(
        f"CREATE VIEW {view_name} AS "
        f"SELECT * FROM read_parquet('{file_path}')"
    )


# ============================================================
# 1. DIMENSION VALIDATION
# ============================================================

print("\n1. DIMENSION VALIDATION")
print("-" * 65)

dimension_checks = [
    ("dim_customers", 99441, "customer_id"),
    ("dim_products", 32951, "product_id"),
    ("dim_sellers", 3095, "seller_id"),
    ("dim_date", 774, "date_key"),
]

for table, expected_rows, primary_key in dimension_checks:

    actual_rows = scalar(
        f"SELECT COUNT(*) FROM {table}"
    )

    unique_keys = scalar(
        f"""
        SELECT COUNT(DISTINCT {primary_key})
        FROM {table}
        """
    )

    null_keys = scalar(
        f"""
        SELECT COUNT(*)
        FROM {table}
        WHERE {primary_key} IS NULL
        """
    )

    check(
        f"{table}: expected row count",
        actual_rows == expected_rows,
        f"Expected: {expected_rows}, Actual: {actual_rows}"
    )

    check(
        f"{table}: primary key uniqueness",
        unique_keys == actual_rows,
        f"Rows: {actual_rows}, Unique keys: {unique_keys}"
    )

    check(
        f"{table}: primary key null check",
        null_keys == 0,
        f"Null keys: {null_keys}"
    )


# ============================================================
# 2. FACT TABLE VALIDATION
# ============================================================

print("\n2. FACT TABLE VALIDATION")
print("-" * 65)

# Fact order items grain:
# One row per (order_id, order_item_id)

items_rows = scalar(
    "SELECT COUNT(*) FROM fact_order_items"
)

unique_items = scalar(
    """
    SELECT COUNT(*)
    FROM (
        SELECT order_id, order_item_id
        FROM fact_order_items
        GROUP BY order_id, order_item_id
    ) t
    """
)

check(
    "fact_order_items: expected row count",
    items_rows == 112650,
    f"Expected: 112650, Actual: {items_rows}"
)

check(
    "fact_order_items: grain uniqueness",
    unique_items == items_rows,
    f"Rows: {items_rows}, Unique combinations: {unique_items}"
)


# Fact payments grain:
# One row per (order_id, payment_sequential)

payments_rows = scalar(
    "SELECT COUNT(*) FROM fact_payments"
)

unique_payments = scalar(
    """
    SELECT COUNT(*)
    FROM (
        SELECT order_id, payment_sequential
        FROM fact_payments
        GROUP BY order_id, payment_sequential
    ) t
    """
)

check(
    "fact_payments: expected row count",
    payments_rows == 103886,
    f"Expected: 103886, Actual: {payments_rows}"
)

check(
    "fact_payments: grain uniqueness",
    unique_payments == payments_rows,
    f"Rows: {payments_rows}, Unique combinations: {unique_payments}"
)


# ============================================================
# 3. NULL KEY VALIDATION
# ============================================================

print("\n3. NULL KEY VALIDATION")
print("-" * 65)

null_checks = {
    "fact_order_items": [
        "order_id",
        "order_item_id",
        "customer_id",
        "product_id",
        "seller_id",
        "purchase_date_key",
    ],
    "fact_payments": [
        "order_id",
        "payment_sequential",
        "customer_id",
        "purchase_date_key",
    ],
}

for table, columns in null_checks.items():

    for column in columns:

        null_count = scalar(
            f"""
            SELECT COUNT(*)
            FROM {table}
            WHERE {column} IS NULL
            """
        )

        check(
            f"{table}: {column} has no nulls",
            null_count == 0,
            f"Null count: {null_count}"
        )


# ============================================================
# 4. REFERENTIAL INTEGRITY VALIDATION
# ============================================================

print("\n4. REFERENTIAL INTEGRITY VALIDATION")
print("-" * 65)


def check_foreign_key(
    fact_table,
    fact_column,
    dimension_table,
    dimension_column
):
    unmatched = scalar(
        f"""
        SELECT COUNT(*)
        FROM {fact_table} f
        LEFT JOIN {dimension_table} d
            ON f.{fact_column} = d.{dimension_column}
        WHERE d.{dimension_column} IS NULL
        """
    )

    check(
        f"{fact_table}.{fact_column} -> "
        f"{dimension_table}.{dimension_column}",
        unmatched == 0,
        f"Unmatched records: {unmatched}"
    )


# Order items relationships

check_foreign_key(
    "fact_order_items", "customer_id",
    "dim_customers", "customer_id"
)

check_foreign_key(
    "fact_order_items", "product_id",
    "dim_products", "product_id"
)

check_foreign_key(
    "fact_order_items", "seller_id",
    "dim_sellers", "seller_id"
)

check_foreign_key(
    "fact_order_items", "purchase_date_key",
    "dim_date", "date_key"
)


# Payment relationships

check_foreign_key(
    "fact_payments", "customer_id",
    "dim_customers", "customer_id"
)

check_foreign_key(
    "fact_payments", "purchase_date_key",
    "dim_date", "date_key"
)


# ============================================================
# 5. SOURCE-TO-FACT RECONCILIATION
# ============================================================

print("\n5. SOURCE-TO-FACT RECONCILIATION")
print("-" * 65)


# Order items reconciliation

source_items_count = scalar(
    "SELECT COUNT(*) FROM silver_order_items"
)

fact_items_count = scalar(
    "SELECT COUNT(*) FROM fact_order_items"
)

source_price = scalar(
    "SELECT SUM(price) FROM silver_order_items"
)

fact_price = scalar(
    "SELECT SUM(price) FROM fact_order_items"
)

source_freight = scalar(
    "SELECT SUM(freight_value) FROM silver_order_items"
)

fact_freight = scalar(
    "SELECT SUM(freight_value) FROM fact_order_items"
)

check(
    "Order items: source vs fact row count",
    source_items_count == fact_items_count,
    f"Source: {source_items_count}, Fact: {fact_items_count}"
)

check(
    "Order items: product revenue reconciliation",
    source_price == fact_price,
    f"Source: {source_price}, Fact: {fact_price}"
)

check(
    "Order items: freight reconciliation",
    source_freight == fact_freight,
    f"Source: {source_freight}, Fact: {fact_freight}"
)


# Payment reconciliation

source_payments_count = scalar(
    "SELECT COUNT(*) FROM silver_order_payments"
)

fact_payments_count = scalar(
    "SELECT COUNT(*) FROM fact_payments"
)

source_payment_value = scalar(
    "SELECT SUM(payment_value) FROM silver_order_payments"
)

fact_payment_value = scalar(
    "SELECT SUM(payment_value) FROM fact_payments"
)

check(
    "Payments: source vs fact row count",
    source_payments_count == fact_payments_count,
    f"Source: {source_payments_count}, Fact: {fact_payments_count}"
)

check(
    "Payments: total payment reconciliation",
    source_payment_value == fact_payment_value,
    f"Source: {source_payment_value}, Fact: {fact_payment_value}"
)


# ============================================================
# 6. FINAL SUMMARY
# ============================================================

print("\n" + "=" * 65)
print("GOLD LAYER VALIDATION SUMMARY")
print("=" * 65)

print(f"Total checks : {total_checks}")
print(f"Passed       : {passed_checks}")
print(f"Failed       : {failed_checks}")

if failed_checks == 0:
    print("\nALL GOLD QUALITY CHECKS PASSED!")
else:
    print("\nGOLD QUALITY VALIDATION FAILED.")
    print("Review the failed checks above.")

print("=" * 65)

con.close()
