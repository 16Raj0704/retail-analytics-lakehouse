
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

SOURCE_FILE = (
    BASE_DIR / "data" / "silver"
    / "category_translation.parquet"
)

OUTPUT_FILE = (
    BASE_DIR / "data" / "silver"
    / "category_translation_enriched.parquet"
)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

print("=" * 60)
print("CATEGORY TRANSLATION ENRICHMENT")
print("=" * 60)

con.execute(f"""
    COPY (
        SELECT
            product_category_name,
            product_category_name_english,
            ingestion_timestamp,
            source_file
        FROM read_parquet('{SOURCE_FILE.as_posix()}')

        UNION ALL

        SELECT
            'portateis_cozinha_e_preparadores_de_alimentos',
            'portable_kitchen_and_food_preparers',
            CURRENT_TIMESTAMP,
            'manual_verified_mapping'

        UNION ALL

        SELECT
            'pc_gamer',
            'gaming_pc',
            CURRENT_TIMESTAMP,
            'manual_verified_mapping'

    )
    TO '{OUTPUT_FILE.as_posix()}'
    (FORMAT PARQUET, COMPRESSION ZSTD)
""")

print("\nEnrichment completed.")

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT product_category_name) AS unique_keys
    FROM read_parquet('{OUTPUT_FILE.as_posix()}')
""").fetchone()

print("Total category mappings:", result[0])
print("Unique Portuguese keys:", result[1])

print("\nNew mappings:")

rows = con.execute(f"""
    SELECT
        product_category_name,
        product_category_name_english
    FROM read_parquet('{OUTPUT_FILE.as_posix()}')
    WHERE source_file = 'manual_verified_mapping'
""").fetchall()

for portuguese, english in rows:
    print(f"{portuguese} -> {english}")

print("\nOutput:", OUTPUT_FILE)

con.close()