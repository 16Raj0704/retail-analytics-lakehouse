
import sqlite3

connection = sqlite3.connect(
    "data/bronze/ingestion_metadata.db"
)

results = connection.execute("""
    SELECT
        source_file,
        row_count,
        status,
        ingestion_timestamp
    FROM ingestion_log
    ORDER BY source_file
""").fetchall()

print("\nBRONZE INGESTION METADATA")
print("-" * 80)

for row in results:
    print(row)

print("\nTotal successfully ingested files:",
      len(results))

connection.close()