
import duckdb
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_FILE = BASE_DIR / "data" / "bronze" / "olist_order_reviews_dataset.parquet"
SILVER_FILE = BASE_DIR / "data" / "silver" / "reviews.parquet"

SILVER_FILE.parent.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

print("=" * 55)
print("SILVER REVIEWS TRANSFORMATION")
print("=" * 55)

# Transform source records without removing duplicates.
con.execute(f"""
    COPY (
        SELECT
            TRIM(review_id) AS review_id,
            TRIM(order_id) AS order_id,

            TRY_CAST(review_score AS INTEGER) AS review_score,

            review_comment_title,
            review_comment_message,

            TRY_CAST(review_creation_date AS TIMESTAMP)
                AS review_creation_date,

            TRY_CAST(review_answer_timestamp AS TIMESTAMP)
                AS review_answer_timestamp,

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

print("\nREVIEW VALIDATION")
print("-" * 55)

result = con.execute(f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT review_id) AS unique_review_ids,
        COUNT(*) - COUNT(review_id) AS null_review_ids,
        COUNT(*) - COUNT(order_id) AS null_order_ids,
        COUNT(*) FILTER (
            WHERE review_score IS NULL
        ) AS null_scores,
        COUNT(*) FILTER (
            WHERE review_score NOT BETWEEN 1 AND 5
        ) AS invalid_scores,
        COUNT(*) FILTER (
            WHERE review_creation_date IS NULL
        ) AS missing_creation_dates,
        COUNT(*) FILTER (
            WHERE review_answer_timestamp IS NULL
        ) AS missing_answer_timestamps

    FROM read_parquet('{SILVER_FILE.as_posix()}')
""").fetchone()

labels = [
    "Total rows",
    "Unique review IDs",
    "Null review IDs",
    "Null order IDs",
    "Null review scores",
    "Invalid review scores",
    "Missing creation dates",
    "Missing answer timestamps"
]

for label, value in zip(labels, result):
    print(f"{label}: {value}")

# --------------------------------------------------
# DUPLICATE INVESTIGATION
# --------------------------------------------------

print("\nDUPLICATE REVIEW INVESTIGATION")
print("-" * 55)

duplicate_review_ids = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT review_id
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY review_id
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

duplicate_review_order_pairs = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT review_id, order_id
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY review_id, order_id
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

review_ids_linked_to_multiple_orders = con.execute(f"""
    SELECT COUNT(*)
    FROM (
        SELECT review_id
        FROM read_parquet('{SILVER_FILE.as_posix()}')
        GROUP BY review_id
        HAVING COUNT(DISTINCT order_id) > 1
    )
""").fetchone()[0]

print(f"Review IDs appearing multiple times: {duplicate_review_ids}")
print(f"Duplicate (review_id, order_id) pairs: {duplicate_review_order_pairs}")
print(f"Review IDs linked to multiple orders: {review_ids_linked_to_multiple_orders}")

# --------------------------------------------------
# REVIEW SCORE DISTRIBUTION
# --------------------------------------------------

print("\nREVIEW SCORE DISTRIBUTION")
print("-" * 55)

scores = con.execute(f"""
    SELECT
        review_score,
        COUNT(*) AS review_count
    FROM read_parquet('{SILVER_FILE.as_posix()}')
    GROUP BY review_score
    ORDER BY review_score
""").fetchall()

for score, count in scores:
    print(f"Score {score}: {count}")

print("\nOutput:", SILVER_FILE)

con.close()