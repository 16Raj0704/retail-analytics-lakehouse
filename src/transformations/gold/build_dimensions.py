
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[3]

SILVER = BASE_DIR / "data" / "silver"
GOLD = BASE_DIR / "data" / "gold"

DIMENSIONS = GOLD / "dimensions"
DIMENSIONS.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

def silver(name):
    return (SILVER / name).as_posix()

def output(name):
    return (DIMENSIONS / name).as_posix()

print("=" * 65)
print("GOLD LAYER - DIMENSION TABLES")
print("=" * 65)

# --------------------------------------------------
# 1. CUSTOMER DIMENSION
# --------------------------------------------------

print("\n1. BUILDING DIM_CUSTOMERS")

con.execute(f"""
    COPY (
        SELECT
            customer_id,
            customer_unique_id,
            customer_zip_code_prefix,
            customer_city,
            customer_state
        FROM read_parquet('{silver("customers.parquet")}')
    )
    TO '{output("dim_customers.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# --------------------------------------------------
# 2. PRODUCT DIMENSION
# --------------------------------------------------

print("2. BUILDING DIM_PRODUCTS")

con.execute(f"""
    COPY (
        SELECT
            p.product_id,

            p.product_category_name,

            c.product_category_name_english,

            p.product_name_length,
            p.product_description_length,
            p.product_photos_qty,

            p.product_weight_g,
            p.product_length_cm,
            p.product_height_cm,
            p.product_width_cm

        FROM read_parquet('{silver("products.parquet")}') p

        LEFT JOIN read_parquet(
            '{silver("category_translation_enriched.parquet")}'
        ) c
        ON p.product_category_name =
           c.product_category_name
    )
    TO '{output("dim_products.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# --------------------------------------------------
# 3. SELLER DIMENSION
# --------------------------------------------------

print("3. BUILDING DIM_SELLERS")

con.execute(f"""
    COPY (
        SELECT
            seller_id,
            seller_zip_code_prefix,
            seller_city,
            seller_state
        FROM read_parquet('{silver("sellers.parquet")}')
    )
    TO '{output("dim_sellers.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# --------------------------------------------------
# 4. DATE DIMENSION
# --------------------------------------------------

print("4. BUILDING DIM_DATE")

# Generate calendar dates from the earliest to latest
# order purchase date.

con.execute(f"""
    CREATE OR REPLACE TEMP VIEW order_date_range AS
    SELECT
        CAST(MIN(order_purchase_timestamp) AS DATE) AS min_date,
        CAST(MAX(order_purchase_timestamp) AS DATE) AS max_date
    FROM read_parquet('{silver("orders.parquet")}')
""")

con.execute(f"""
    COPY (
        SELECT
            CAST(
                STRFTIME(calendar_date, '%Y%m%d')
                AS INTEGER
            ) AS date_key,

            calendar_date AS full_date,

            EXTRACT(YEAR FROM calendar_date) AS year,

            EXTRACT(QUARTER FROM calendar_date) AS quarter,

            EXTRACT(MONTH FROM calendar_date) AS month,

            STRFTIME(calendar_date, '%B') AS month_name,

            STRFTIME(calendar_date, '%Y-%m') AS year_month,

            EXTRACT(DAY FROM calendar_date) AS day,

            STRFTIME(calendar_date, '%A') AS day_name,

            EXTRACT(ISODOW FROM calendar_date)
                AS day_of_week,

            CASE
                WHEN EXTRACT(ISODOW FROM calendar_date)
                     IN (6, 7)
                THEN TRUE
                ELSE FALSE
            END AS is_weekend

        FROM order_date_range,

        GENERATE_SERIES(
            min_date,
            max_date,
            INTERVAL 1 DAY
        ) AS dates(calendar_date)

        ORDER BY calendar_date
    )
    TO '{output("dim_date.parquet")}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

# --------------------------------------------------
# 5. VALIDATION
# --------------------------------------------------

print("\nDIMENSION TABLE VALIDATION")
print("-" * 65)

tables = [
    ("dim_customers", "dim_customers.parquet", "customer_id"),
    ("dim_products", "dim_products.parquet", "product_id"),
    ("dim_sellers", "dim_sellers.parquet", "seller_id"),
    ("dim_date", "dim_date.parquet", "date_key")
]

for table, filename, key in tables:

    path = output(filename)

    result = con.execute(f"""
        SELECT
            COUNT(*),
            COUNT(DISTINCT {key}),
            COUNT(*) FILTER (WHERE {key} IS NULL)
        FROM read_parquet('{path}')
    """).fetchone()

    print(f"\n{table}")
    print(f"Total rows: {result[0]:,}")
    print(f"Unique keys: {result[1]:,}")
    print(f"Null keys: {result[2]}")

print("\n" + "=" * 65)
print("GOLD DIMENSION BUILD COMPLETED")
print("=" * 65)

con.close()