
import os
import duckdb

BRONZE_PATH = "data/bronze/olist_products_dataset.parquet"
SILVER_DIR = "data/silver"
OUTPUT_PATH = os.path.join(SILVER_DIR, "products.parquet")

os.makedirs(SILVER_DIR, exist_ok=True)

con = duckdb.connect(":memory:")

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

bronze = os.path.abspath(BRONZE_PATH).replace("\\", "/")
output = os.path.abspath(OUTPUT_PATH).replace("\\", "/")

bronze = bronze.replace("'", "''")
output = output.replace("'", "''")

print("=" * 55)
print("SILVER PRODUCTS TRANSFORMATION")
print("=" * 55)

query = f"""
    SELECT
        TRIM(product_id) AS product_id,

        LOWER(TRIM(product_category_name))
            AS product_category_name,

        TRY_CAST(product_name_lenght AS INTEGER)
            AS product_name_length,

        TRY_CAST(product_description_lenght AS INTEGER)
            AS product_description_length,

        TRY_CAST(product_photos_qty AS INTEGER)
            AS product_photos_qty,

        TRY_CAST(product_weight_g AS INTEGER)
            AS product_weight_g,

        TRY_CAST(product_length_cm AS INTEGER)
            AS product_length_cm,

        TRY_CAST(product_height_cm AS INTEGER)
            AS product_height_cm,

        TRY_CAST(product_width_cm AS INTEGER)
            AS product_width_cm,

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

        COUNT(DISTINCT product_id) AS unique_products,

        COUNT(*) - COUNT(product_id)
            AS null_product_ids,

        COUNT(*) FILTER (
            WHERE product_category_name IS NULL
        ) AS missing_categories,

        COUNT(*) FILTER (
            WHERE product_name_length IS NULL
        ) AS missing_name_lengths,

        COUNT(*) FILTER (
            WHERE product_description_length IS NULL
        ) AS missing_descriptions,

        COUNT(*) FILTER (
            WHERE product_photos_qty IS NULL
        ) AS missing_photo_counts,

        COUNT(*) FILTER (
            WHERE product_weight_g IS NULL
        ) AS missing_weights,

        COUNT(*) FILTER (
            WHERE product_length_cm IS NULL
        ) AS missing_lengths

    FROM read_parquet('{output}')
""").fetchone()

print("\nPRODUCT VALIDATION")

labels = [
    "Total rows",
    "Unique products",
    "Null product IDs",
    "Missing categories",
    "Missing name lengths",
    "Missing descriptions",
    "Missing photo counts",
    "Missing weights",
    "Missing lengths"
]

for label, value in zip(labels, result):
    print(f"{label}: {value}")

# Check negative physical measurements

negative_values = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{output}')
    WHERE product_weight_g < 0
       OR product_length_cm < 0
       OR product_height_cm < 0
       OR product_width_cm < 0
""").fetchone()[0]

print("Records with negative physical measurements:", negative_values)

# Check product categories

print("\nTOP 10 PRODUCT CATEGORIES")

categories = con.execute(f"""
    SELECT
        product_category_name,
        COUNT(*) AS total_products

    FROM read_parquet('{output}')

    GROUP BY product_category_name
    ORDER BY total_products DESC
    LIMIT 10
""").fetchall()

for category, count in categories:
    print(category, ":", count)

print("\nOutput:", OUTPUT_PATH)

con.close()