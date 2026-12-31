
import csv
import os

DATA_PATH = "data/raw"

PRIMARY_KEYS = {
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_orders_dataset.csv": ["order_id"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "olist_order_items_dataset.csv": [
        "order_id", "order_item_id"
    ],
    "olist_order_reviews_dataset.csv": ["review_id"],
}

for filename in os.listdir(DATA_PATH):

    if not filename.endswith(".csv"):
        continue

    filepath = os.path.join(DATA_PATH, filename)

    row_count = 0
    missing_values = {}
    duplicate_count = 0
    seen_keys = set()

    print("\n" + "=" * 60)
    print("PROFILING:", filename)

    with open(
        filepath,
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        columns = reader.fieldnames

        for column in columns:
            missing_values[column] = 0

        key_columns = PRIMARY_KEYS.get(filename, [])

        for row in reader:

            row_count += 1

            # Check missing values
            for column in columns:

                value = row.get(column)

                if value is None or value.strip() == "":
                    missing_values[column] += 1

            # Check duplicate keys
            if key_columns:

                key = tuple(
                    row[column] for column in key_columns
                )

                if key in seen_keys:
                    duplicate_count += 1
                else:
                    seen_keys.add(key)

    print("Total rows:", row_count)
    print("Total columns:", len(columns))
    print("Column names:", columns)

    print("\nMissing values:")

    for column, count in missing_values.items():

        if count > 0:
            print(column, ":", count)

    if not any(missing_values.values()):
        print("No missing values found.")

    print("\nDuplicate primary keys:", duplicate_count)

print("\nDATA PROFILING COMPLETED!")
