
import csv
from collections import Counter

FILE_PATH = "data/raw/olist_order_reviews_dataset.csv"

first_record_by_id = {}
differing_columns = Counter()
duplicate_ids = set()
order_id_conflicts = 0
score_conflicts = 0
samples = []

with open(FILE_PATH, "r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        review_id = row["review_id"]

        if review_id not in first_record_by_id:
            first_record_by_id[review_id] = row
            continue

        original = first_record_by_id[review_id]
        duplicate_ids.add(review_id)

        changed_fields = []

        for column in reader.fieldnames:
            if row[column] != original[column]:
                differing_columns[column] += 1
                changed_fields.append(column)

        if row["order_id"] != original["order_id"]:
            order_id_conflicts += 1

        if row["review_score"] != original["review_score"]:
            score_conflicts += 1

        if len(samples) < 5:
            samples.append((review_id, original, row, changed_fields))

print("\nREVIEW CONFLICT ANALYSIS")
print("-" * 50)

print("Distinct duplicate review IDs:", len(duplicate_ids))
print("\nColumns that differ (number of additional records):")

for column, count in differing_columns.most_common():
    print(f"{column}: {count}")

print("\nOrder ID conflicts:", order_id_conflicts)
print("Review score conflicts:", score_conflicts)

print("\nSAMPLE COMPARISONS")
print("-" * 50)

for review_id, original, duplicate, changed_fields in samples:
    print("\nReview ID:", review_id)
    print("Different columns:", changed_fields)

    for column in changed_fields:
        print(f"  {column}:")
        print("    Original :", repr(original[column]))
        print("    Duplicate:", repr(duplicate[column]))

print("\nAnalysis completed!")