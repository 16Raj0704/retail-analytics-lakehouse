
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_FILE = (
    BASE_DIR / "data" / "bronze"
    / "olist_geolocation_dataset.parquet"
)

SILVER_FILE = (
    BASE_DIR / "data" / "silver"
    / "geolocation.parquet"
)

SILVER_FILE.parent.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

print("=" * 60)
print("SILVER GEOLOCATION TRANSFORMATION")
print("=" * 60)

# --------------------------------------------------
# TRANSFORMATION
# --------------------------------------------------

con.execute(f"""
    COPY (
        SELECT
            TRIM(geolocation_zip_code_prefix)
                AS geolocation_zip_code_prefix,

            TRY_CAST(geolocation_lat AS DOUBLE)
                AS geolocation_lat,

            TRY_CAST(geolocation_lng AS DOUBLE)
                AS geolocation_lng,

            LOWER(TRIM(geolocation_city))
                AS geolocation_city,

            UPPER(TRIM(geolocation_state))
                AS geolocation_state,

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

print("\nGEOLOCATION VALIDATION")
print("-" * 60)

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,

        COUNT(*) FILTER (
            WHERE geolocation_zip_code_prefix IS NULL
               OR geolocation_zip_code_prefix = ''
        ) AS missing_zip_codes,

        COUNT(*) FILTER (
            WHERE geolocation_lat IS NULL
        ) AS missing_latitudes,

        COUNT(*) FILTER (
            WHERE geolocation_lng IS NULL
        ) AS missing_longitudes,

        COUNT(*) FILTER (
            WHERE geolocation_lat NOT BETWEEN -90 AND 90
        ) AS invalid_latitudes,

        COUNT(*) FILTER (
            WHERE geolocation_lng NOT BETWEEN -180 AND 180
        ) AS invalid_longitudes,

        COUNT(*) FILTER (
            WHERE geolocation_city IS NULL
               OR geolocation_city = ''
        ) AS missing_cities,

        COUNT(*) FILTER (
            WHERE geolocation_state IS NULL
               OR geolocation_state = ''
        ) AS missing_states

    FROM read_parquet('{SILVER_FILE.as_posix()}')
""").fetchone()

labels = [
    "Total rows",
    "Missing ZIP codes",
    "Missing latitudes",
    "Missing longitudes",
    "Invalid latitudes",
    "Invalid longitudes",
    "Missing cities",
    "Missing states"
]

for label, value in zip(labels, result):
    print(f"{label}: {value}")

# --------------------------------------------------
# DUPLICATE AND DISTRIBUTION ANALYSIS
# --------------------------------------------------

print("\nGEOLOCATION DUPLICATE ANALYSIS")
print("-" * 60)

duplicate_rows = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT
            geolocation_zip_code_prefix,
            geolocation_lat,
            geolocation_lng,
            geolocation_city,
            geolocation_state
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY ALL
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

print(f"Distinct duplicated location combinations: {duplicate_rows}")

unique_zip_codes = con.execute(f"""
    SELECT COUNT(DISTINCT geolocation_zip_code_prefix)
    FROM read_parquet('{SILVER_FILE.as_posix()}')
""").fetchone()[0]

print(f"Unique ZIP prefixes: {unique_zip_codes}")

print("\nTOP 10 STATES BY GEOLOCATION RECORDS")
print("-" * 60)

states = con.execute(f"""
    SELECT
        geolocation_state,
        COUNT(*) AS location_records
    FROM read_parquet('{SILVER_FILE.as_posix()}')
    GROUP BY geolocation_state
    ORDER BY location_records DESC
    LIMIT 10
""").fetchall()

for state, count in states:
    print(f"{state}: {count}")

print("\nOutput:", SILVER_FILE)

con.close()