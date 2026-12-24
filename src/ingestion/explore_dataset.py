import os
import csv

DATA_PATH = "data/raw"

for filename in os.listdir(DATA_PATH):

    if filename.endswith(".csv"):

        filepath = os.path.join(DATA_PATH, filename)

        file_size = os.path.getsize(filepath) / (1024 * 1024)

        print("\n" + "=" * 50)
        print("File:", filename)
        print(f"Size: {file_size:.2f} MB")

        with open(
            filepath,
            "r",
            encoding="utf-8"
        ) as file:

            reader = csv.reader(file)

            columns = next(reader)
            print("Columns:", columns)

            print("Sample records:")

            for i, row in enumerate(reader):

                print(row)

                if i == 2:
                    break