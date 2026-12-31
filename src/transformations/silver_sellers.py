
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_FILE = BASE_DIR / "data" / "bronze" / "olist_sellers_dataset.parquet"
SILVER_FILE = BASE_DIR / "data" / "silver" / "sellers.parquet"

SILVER_FILE.parent.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

print("=" * 55)
print("SILVER SELLERS TRANSFORMATION")
print("=" * 55)

con.execute(f"""
    COPY (
        SELECT
            TRIM(seller_id) AS seller_id,

            TRIM(seller_zip_code_prefix)
                AS seller_zip_code_prefix,

            LOWER(TRIM(seller_city))
                AS seller_city,

            UPPER(TRIM(seller_state))
                AS seller_state,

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

print("\nSELLER VALIDATION")
print("-" * 55)

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT seller_id) AS unique_sellers,

        COUNT(*) FILTER (
            WHERE seller_id IS NULL OR seller_id = ''
        ) AS missing_seller_ids,

        COUNT(*) FILTER (
            WHERE seller_zip_code_prefix IS NULL
               OR seller_zip_code_prefix = ''
        ) AS missing_zip_codes,

        COUNT(*) FILTER (
            WHERE seller_city IS NULL OR seller_city = ''
        ) AS missing_cities,

        COUNT(*) FILTER (
            WHERE seller_state IS NULL OR seller_state = ''
        ) AS missing_states

    FROM read_parquet('{SILVER_FILE.as_posix()}')
""").fetchone()

labels = [
    "Total rows",
    "Unique sellers",
    "Missing seller IDs",
    "Missing ZIP codes",
    "Missing cities",
    "Missing states"
]

for label, value in zip(labels, result):
    print(f"{label}: {value}")

# Check duplicate seller IDs
duplicate_ids = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT seller_id
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY seller_id
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

print(f"Duplicate seller IDs: {duplicate_ids}")

# State distribution
print("\nSELLERS BY STATE")
print("-" * 55)

states = con.execute(f"""
    SELECT
        seller_state,
        COUNT(*) AS seller_count
    FROM read_parquet('{SILVER_FILE.as_posix()}')
    GROUP BY seller_state
    ORDER BY seller_count DESC
""").fetchall()

for state, count in states:
    print(f"{state}: {count}")

print("\nOutput:", SILVER_FILE)

con.close()