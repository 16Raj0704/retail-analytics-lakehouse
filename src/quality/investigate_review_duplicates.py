
import csv
from collections import defaultdict

FILE_PATH = "data/raw/olist_order_reviews_dataset.csv"

first_record_by_id = {}
duplicate_records = []
duplicate_ids = set()
conflicting_ids = set()

with open(FILE_PATH, "r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        review_id = row["review_id"]

        if review_id not in first_record_by_id:
            first_record_by_id[review_id] = row
        else:
            duplicate_ids.add(review_id)
            duplicate_records.append(row)

            if row != first_record_by_id[review_id]:
                conflicting_ids.add(review_id)

print("DUPLICATE REVIEW INVESTIGATION")
print("-" * 45)

print("Duplicate review IDs:", len(duplicate_ids))
print("Additional duplicate records:", len(duplicate_records))
print("IDs with conflicting records:", len(conflicting_ids))

print("\nSample duplicate records:")

shown = 0

for row in duplicate_records:
    if row["review_id"] in conflicting_ids:
        print("\nReview ID:", row["review_id"])
        print("Order ID:", row["order_id"])
        print("Review score:", row["review_score"])
        print("Comment title:", row["review_comment_title"])
        print("Comment message:", row["review_comment_message"])

        shown += 1

        if shown == 5:
            break

print("\nInvestigation completed!")