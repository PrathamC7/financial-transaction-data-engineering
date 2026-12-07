
import csv
from pathlib import Path


files = [
    Path("data/customers/customers.csv"),
    Path("data/merchants/merchants.csv"),
]

EMAIL = "prathaamc790@gmail.com"


for path in files:

    if not path.exists():
        print(f"File not found: {path}")
        continue

    with path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        fieldnames = reader.fieldnames or []
        rows = list(reader)

    if "email" not in fieldnames:
        fieldnames.append("email")

    for row in rows:
        row["email"] = EMAIL

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(rows)

    print(
        f"Updated {path} with {len(rows)} rows; "
        f"header={fieldnames}"
    )
