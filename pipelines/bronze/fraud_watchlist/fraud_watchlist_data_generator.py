
from __future__ import annotations

import json
import pandas as pd
import time
# from CONSTANTS import FRAUD_WATCHLIST_PATH
from datetime import datetime
from pathlib import Path


# Directory configuration
BASE_DIR = Path(__file__).resolve().parent

CSV_PATH = BASE_DIR / "fraud_watchlist.csv"
OUTPUT_PATH = BASE_DIR / "source_data"


def main():

    # Read CSV file
    df = pd.read_csv(CSV_PATH)

    # Ensure entity_id is always a string
    df["entity_id"] = df["entity_id"].astype(str)

    # Create output directory if it doesn't exist
    OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

    # Find the latest watchlist ID from existing JSON files
    max_id_num = 0

    existing_files = list(OUTPUT_PATH.glob("*.json"))
    # print("Output directory:", OUTPUT_PATH.resolve())
    # print("Existing JSON files:", len(existing_files))

    # for file_path in existing_files:
    #     print(file_path.name)
    if existing_files:

        print(f"Found {len(existing_files)} existing files.")

        for file_path in existing_files:

            try:
                with file_path.open("r", encoding="utf-8") as file:
                    data = json.load(file)

                watchlist_id = str(data.get("watchlist_id", ""))

                if watchlist_id.startswith("wl"):
                    id_num = int(watchlist_id[2:])
                    max_id_num = max(max_id_num, id_num)

            except (json.JSONDecodeError, ValueError, OSError):
                continue

        # Skip already generated records
        df["_id_num"] = df["watchlist_id"].astype(str).str[2:].astype(int)

        df = (
            df[df["_id_num"] > max_id_num]
            .drop(columns=["_id_num"])
            .reset_index(drop=True)
        )

    if df.empty:
        print("All records have already been processed!")
        return

    print(f"Generating {len(df)} JSON files.")

    # Generate one JSON file per CSV row
    for index, row in df.iterrows():

        row_dict = row.to_dict()

        row_dict["entity_id"] = str(row_dict["entity_id"])

        # Generate unique filename
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")

        filename = f"fraud_watchlist_{timestamp}_{index}.json"

        file_path = OUTPUT_PATH / filename

        # Write JSON record
        with file_path.open("w", encoding="utf-8") as file:
            json.dump(row_dict, file)

        print(
            f"Generated {filename} | "
            f"Watchlist ID: {row_dict.get('watchlist_id')}"
        )

        # Simulate continuously arriving files
        if index < len(df) - 1:
            time.sleep(5)

    print(f"Completed! Generated {len(df)} JSON files.")


if __name__ == "__main__":
    main()
