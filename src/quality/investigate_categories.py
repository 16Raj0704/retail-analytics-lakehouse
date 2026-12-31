
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]
SILVER_DIR = BASE_DIR / "data" / "silver"

products = (SILVER_DIR / "products.parquet").as_posix()
categories = (
    SILVER_DIR / "category_translation.parquet"
).as_posix()

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")

print("=" * 60)
print("UNTRANSLATED PRODUCT CATEGORY INVESTIGATION")
print("=" * 60)

result = con.execute(f"""
    SELECT
        p.product_category_name,
        COUNT(*) AS product_count
    FROM read_parquet('{products}') AS p
    WHERE p.product_category_name IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM read_parquet('{categories}') AS c
          WHERE c.product_category_name =
                p.product_category_name
      )
    GROUP BY p.product_category_name
    ORDER BY product_count DESC
""").fetchall()

print("\nUntranslated categories:")
print("-" * 60)

for category, count in result:
    print(f"{category:<45} {count}")

print("\nTotal untranslated categories:", len(result))
print(
    "Total affected products:",
    sum(count for _, count in result)
)

# Also inspect NULL categories separately.
null_count = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{products}')
    WHERE product_category_name IS NULL
""").fetchone()[0]

print("\nProducts with NULL categories:", null_count)

con.close()