
import os
import csv
import hashlib
import sqlite3
from datetime import datetime, timezone

import duckdb

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

RAW_DIR = "data/raw"
BRONZE_DIR = "data/bronze"
TEMP_DIR = os.path.join(BRONZE_DIR, "temp")

METADATA_DB = os.path.join(BRONZE_DIR, "ingestion_metadata.db")

MEMORY_LIMIT = "512MB"
THREADS = 2

# --------------------------------------------------
# INITIALIZE DIRECTORIES
# --------------------------------------------------

os.makedirs(BRONZE_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

# --------------------------------------------------
# FILE HASHING
# --------------------------------------------------

def calculate_file_hash(filepath):

    sha256 = hashlib.sha256()

    with open(filepath, "rb") as file:

        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()

# --------------------------------------------------
# SQLITE METADATA DATABASE
# --------------------------------------------------

def initialize_metadata_db():

    connection = sqlite3.connect(METADATA_DB)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS ingestion_log (
            source_file TEXT PRIMARY KEY,
            file_hash TEXT NOT NULL,
            row_count INTEGER,
            output_path TEXT,
            ingestion_timestamp TEXT,
            status TEXT
        )
    """)

    connection.commit()

    return connection

# --------------------------------------------------
# CHECK PREVIOUS INGESTION
# --------------------------------------------------

def already_processed(connection, filename, file_hash):

    result = connection.execute("""
        SELECT file_hash
        FROM ingestion_log
        WHERE source_file = ?
        AND status = 'SUCCESS'
    """, (filename,)).fetchone()

    if result and result[0] == file_hash:
        return True

    return False

# --------------------------------------------------
# SQL STRING ESCAPING
# --------------------------------------------------

def sql_string(value):

    return "'" + value.replace("'", "''") + "'"

# --------------------------------------------------
# BRONZE INGESTION
# --------------------------------------------------

def ingest_file(duck_connection, metadata_connection, filename):

    source_path = os.path.abspath(
        os.path.join(RAW_DIR, filename)
    )

    output_filename = filename.replace(".csv", ".parquet")

    output_path = os.path.abspath(
        os.path.join(BRONZE_DIR, output_filename)
    )

    temp_output_path = os.path.abspath(
        os.path.join(TEMP_DIR, output_filename)
    )

    print("\nProcessing:", filename)

    file_hash = calculate_file_hash(source_path)

    # Check idempotency
    if already_processed(
        metadata_connection,
        filename,
        file_hash
    ) and os.path.exists(output_path):

        print("Already processed. Skipping.")
        return

    try:

        source_sql = sql_string(source_path.replace("\\", "/"))
        temp_sql = sql_string(temp_output_path.replace("\\", "/"))

        source_name_sql = sql_string(filename)

        # Read CSV and preserve source values as strings.
        # Add ingestion metadata to every row.

        query = f"""
            SELECT
                *,
                CURRENT_TIMESTAMP AS ingestion_timestamp,
                {source_name_sql} AS source_file
            FROM read_csv_auto(
                {source_sql},
                header = true,
                all_varchar = true,
                sample_size = 20000,
                encoding = 'utf-8'
            )
        """

        # Write to temporary Parquet file first.

        copy_query = f"""
            COPY ({query})
            TO {temp_sql}
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """

        duck_connection.execute(copy_query)

        # Count records in the generated Parquet file.

        parquet_sql = sql_string(
            temp_output_path.replace("\\", "/")
        )

        row_count = duck_connection.execute(
            f"SELECT COUNT(*) FROM read_parquet({parquet_sql})"
        ).fetchone()[0]

        # Replace the previous output only after successful conversion.

        os.replace(temp_output_path, output_path)

        ingestion_timestamp = datetime.now(
            timezone.utc
        ).isoformat()

        # Update metadata.

        metadata_connection.execute("""
            INSERT INTO ingestion_log (
                source_file,
                file_hash,
                row_count,
                output_path,
                ingestion_timestamp,
                status
            )
            VALUES (?, ?, ?, ?, ?, 'SUCCESS')

            ON CONFLICT(source_file)
            DO UPDATE SET
                file_hash = excluded.file_hash,
                row_count = excluded.row_count,
                output_path = excluded.output_path,
                ingestion_timestamp = excluded.ingestion_timestamp,
                status = 'SUCCESS'
        """, (
            filename,
            file_hash,
            row_count,
            output_path,
            ingestion_timestamp
        ))

        metadata_connection.commit()

        print("Bronze ingestion successful!")
        print("Rows:", row_count)
        print("Output:", output_path)

    except Exception as error:

        if os.path.exists(temp_output_path):
            os.remove(temp_output_path)

        metadata_connection.rollback()

        print("INGESTION FAILED:", error)

# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    metadata_connection = initialize_metadata_db()

    duck_connection = duckdb.connect(":memory:")

    duck_connection.execute(
        f"SET memory_limit = '{MEMORY_LIMIT}'"
    )

    duck_connection.execute(
        f"SET threads = {THREADS}"
    )

    duck_connection.execute(
        "SET preserve_insertion_order = false"
    )

    duck_connection.execute(
        "SET temp_directory = " +
        sql_string(os.path.abspath(TEMP_DIR).replace("\\", "/"))
    )

    csv_files = sorted(
        filename
        for filename in os.listdir(RAW_DIR)
        if filename.lower().endswith(".csv")
    )

    print("=" * 60)
    print("RETAIL ANALYTICS LAKEHOUSE")
    print("BRONZE INGESTION STARTED")
    print("=" * 60)

    for filename in csv_files:

        ingest_file(
            duck_connection,
            metadata_connection,
            filename
        )

    duck_connection.close()
    metadata_connection.close()

    print("\n" + "=" * 60)
    print("BRONZE INGESTION COMPLETED")
    print("=" * 60)

if __name__ == "__main__":
    main()