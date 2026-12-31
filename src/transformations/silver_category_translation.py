
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_FILE = (
    BASE_DIR / "data" / "bronze"
    / "product_category_name_translation.parquet"
)

SILVER_FILE = (
    BASE_DIR / "data" / "silver"
    / "category_translation.parquet"
)

SILVER_FILE.parent.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

print("=" * 55)
print("SILVER CATEGORY TRANSLATION")
print("=" * 55)

# Transform and standardize category names.
con.execute(f"""
    COPY (
        SELECT
            LOWER(TRIM(product_category_name))
                AS product_category_name,

            LOWER(TRIM(product_category_name_english))
                AS product_category_name_english,

            ingestion_timestamp,
            source_file

        FROM read_parquet('{BRONZE_FILE.as_posix()}')
    )
    TO '{SILVER_FILE.as_posix()}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

print("\nTransformation completed.")

# --------------------------------------------------
# VALIDATION
# --------------------------------------------------

print("\nCATEGORY TRANSLATION VALIDATION")
print("-" * 55)

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(DISTINCT product_category_name)
            AS unique_portuguese_categories,

        COUNT(*) FILTER (
            WHERE product_category_name IS NULL
               OR product_category_name = ''
        ) AS missing_portuguese_categories,

        COUNT(*) FILTER (
            WHERE product_category_name_english IS NULL
               OR product_category_name_english = ''
        ) AS missing_english_categories

    FROM read_parquet('{SILVER_FILE.as_posix()}')
""").fetchone()

labels = [
    "Total rows",
    "Unique Portuguese categories",
    "Missing Portuguese categories",
    "Missing English categories"
]

for label, value in zip(labels, result):
    print(f"{label}: {value}")

duplicate_keys = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT product_category_name
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY product_category_name
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

print(f"Duplicate Portuguese category keys: {duplicate_keys}")

# --------------------------------------------------
# DISPLAY TRANSLATIONS
# --------------------------------------------------

print("\nCATEGORY TRANSLATIONS")
print("-" * 55)

translations = con.execute(f"""
    SELECT
        product_category_name,
        product_category_name_english
    FROM read_parquet('{SILVER_FILE.as_posix()}')
    ORDER BY product_category_name
    LIMIT 15
""").fetchall()

for portuguese, english in translations:
    print(f"{portuguese} -> {english}")

print("\nOutput:", SILVER_FILE)

con.close()