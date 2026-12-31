
import duckdb
from pathlib import Path

# Project root
BASE_DIR = Path(__file__).resolve().parents[3]

SQL_FILE = BASE_DIR / "sql" / "gold" / "business_analysis.sql"

con = duckdb.connect()

con.execute("SET memory_limit = '512MB'")
con.execute("SET threads = 2")
con.execute("SET preserve_insertion_order = false")

# Read SQL file
sql_content = SQL_FILE.read_text(encoding="utf-8")

# Split queries using semicolon
queries = [
    query.strip()
    for query in sql_content.split(";")
    if query.strip()
]

print("=" * 70)
print("GOLD LAYER - BUSINESS ANALYTICS")
print("=" * 70)

for index, query in enumerate(queries, start=1):

    print(f"\nQUERY {index}")
    print("-" * 70)

    result = con.execute(query)

    columns = [column[0] for column in result.description]
    rows = result.fetchall()

    print(" | ".join(columns))
    print("-" * 70)

    for row in rows:
        print(" | ".join(str(value) for value in row))

    print(f"\nTotal result rows: {len(rows)}")

print("\n" + "=" * 70)
print("BUSINESS ANALYSIS COMPLETED")
print("=" * 70)

con.close()