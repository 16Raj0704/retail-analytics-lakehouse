
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]
SILVER_DIR = BASE_DIR / "data" / "silver"

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

# All Silver dataset paths
files = {
    "customers": (SILVER_DIR / "customers.parquet").as_posix(),
    "orders": (SILVER_DIR / "orders.parquet").as_posix(),
    "order_items": (SILVER_DIR / "order_items.parquet").as_posix(),
    "payments": (SILVER_DIR / "order_payments.parquet").as_posix(),
    "reviews": (SILVER_DIR / "reviews.parquet").as_posix(),
    "products": (SILVER_DIR / "products.parquet").as_posix(),
    "sellers": (SILVER_DIR / "sellers.parquet").as_posix(),
    "categories": (SILVER_DIR / "category_translation_enriched.parquet").as_posix(),
    "geolocation": (SILVER_DIR / "geolocation.parquet").as_posix()
}

def scalar(sql):
    return con.execute(sql).fetchone()[0]

def duplicate_groups(table, columns):
    group_columns = ", ".join(columns)

    return scalar(f"""
        SELECT COUNT(*)
        FROM (
            SELECT {group_columns}
            FROM read_parquet('{files[table]}')
            GROUP BY {group_columns}
            HAVING COUNT(*) > 1
        )
    """)

print("=" * 65)
print("SILVER LAYER - DATA QUALITY VALIDATION")
print("=" * 65)

# --------------------------------------------------
# 1. ROW COUNT VALIDATION
# --------------------------------------------------

print("\n1. ROW COUNT VALIDATION")
print("-" * 65)

for table, path in files.items():
    count = scalar(f"""
        SELECT COUNT(*)
        FROM read_parquet('{path}')
    """)

    print(f"{table:<20}: {count:,}")

# --------------------------------------------------
# 2. PRIMARY / COMPOSITE KEY VALIDATION
# --------------------------------------------------

print("\n2. KEY UNIQUENESS VALIDATION")
print("-" * 65)

key_checks = [
    ("customers", ["customer_id"]),
    ("orders", ["order_id"]),
    ("order_items", ["order_id", "order_item_id"]),
    ("payments", ["order_id", "payment_sequential"]),
    ("reviews", ["review_id", "order_id"]),
    ("products", ["product_id"]),
    ("sellers", ["seller_id"]),
    ("categories", ["product_category_name"])
]

for table, columns in key_checks:
    duplicates = duplicate_groups(table, columns)
    key_name = " + ".join(columns)

    status = "PASS" if duplicates == 0 else "INVESTIGATE"

    print(
        f"{table:<20} | {key_name:<40} | "
        f"Duplicate groups: {duplicates} | {status}"
    )

# --------------------------------------------------
# 3. NULL KEY VALIDATION
# --------------------------------------------------

print("\n3. NULL KEY VALIDATION")
print("-" * 65)

null_checks = [
    ("customers", "customer_id"),
    ("orders", "order_id"),
    ("orders", "customer_id"),
    ("order_items", "order_id"),
    ("order_items", "product_id"),
    ("order_items", "seller_id"),
    ("payments", "order_id"),
    ("reviews", "review_id"),
    ("reviews", "order_id"),
    ("products", "product_id"),
    ("sellers", "seller_id"),
    ("categories", "product_category_name")
]

for table, column in null_checks:
    nulls = scalar(f"""
        SELECT COUNT(*)
        FROM read_parquet('{files[table]}')
        WHERE {column} IS NULL
           OR TRIM(CAST({column} AS VARCHAR)) = ''
    """)

    status = "PASS" if nulls == 0 else "INVESTIGATE"

    print(f"{table}.{column:<35} | Nulls: {nulls} | {status}")

# --------------------------------------------------
# 4. FOREIGN KEY / REFERENTIAL INTEGRITY
# --------------------------------------------------

print("\n4. REFERENTIAL INTEGRITY VALIDATION")
print("-" * 65)

relationships = [
    (
        "Orders -> Customers",
        "orders", "customer_id",
        "customers", "customer_id"
    ),
    (
        "Order items -> Orders",
        "order_items", "order_id",
        "orders", "order_id"
    ),
    (
        "Order items -> Products",
        "order_items", "product_id",
        "products", "product_id"
    ),
    (
        "Order items -> Sellers",
        "order_items", "seller_id",
        "sellers", "seller_id"
    ),
    (
        "Payments -> Orders",
        "payments", "order_id",
        "orders", "order_id"
    ),
    (
        "Reviews -> Orders",
        "reviews", "order_id",
        "orders", "order_id"
    ),
    (
        "Products -> Categories",
        "products", "product_category_name",
        "categories", "product_category_name"
    )
]

for label, child, child_col, parent, parent_col in relationships:

    unmatched = scalar(f"""
        SELECT COUNT(*)
        FROM read_parquet('{files[child]}') AS child
        WHERE child.{child_col} IS NOT NULL
          AND TRIM(CAST(child.{child_col} AS VARCHAR)) <> ''
          AND NOT EXISTS (
              SELECT 1
              FROM read_parquet('{files[parent]}') AS parent
              WHERE parent.{parent_col} = child.{child_col}
          )
    """)

    status = "PASS" if unmatched == 0 else "INVESTIGATE"

    print(f"{label:<35} | Unmatched: {unmatched} | {status}")

# --------------------------------------------------
# 5. PRODUCT CATEGORY COVERAGE
# --------------------------------------------------

print("\n5. PRODUCT CATEGORY COVERAGE")
print("-" * 65)

category_result = con.execute(f"""
    SELECT
        COUNT(*) FILTER (
            WHERE product_category_name IS NULL
        ) AS null_categories,

        COUNT(*) FILTER (
            WHERE product_category_name IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM read_parquet('{files["categories"]}') AS c
                  WHERE c.product_category_name =
                        p.product_category_name
              )
        ) AS untranslated_categories

    FROM read_parquet('{files["products"]}') AS p
""").fetchone()

print(f"Products with NULL category: {category_result[0]}")
print(f"Products with untranslated category: {category_result[1]}")

print("\n" + "=" * 65)
print("SILVER DATA QUALITY VALIDATION COMPLETED")
print("=" * 65)

con.close()