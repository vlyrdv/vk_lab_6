"""Add original publication time and gross flag where the HH export has the ID."""

import argparse
import csv
import gzip
import json
from pathlib import Path
from zipfile import ZipFile


def prepare(projection, hh_archive, output):
    details = {}
    with ZipFile(hh_archive) as archive:
        for name in archive.namelist():
            if name.endswith(".json") and not name.startswith("__MACOSX/"):
                vacancy = json.loads(archive.read(name))
                key = str(vacancy["vacancy_id"])
                if key in details:
                    raise ValueError(f"Duplicate HH source ID: {key}")
                details[key] = (vacancy["published_at"], (vacancy["salary"] or {}).get("gross"))

    with gzip.open(projection, "rt", encoding="utf-8", newline="") as src:
        with gzip.open(output, "wt", encoding="utf-8", newline="") as out:
            reader = csv.DictReader(src)
            writer = csv.DictWriter(out, fieldnames=[*reader.fieldnames, "published_at", "salary_gross"])
            writer.writeheader()
            count = matched = 0
            for row in reader:
                publication, gross = details.get(row["vacancy_id"], (None, None))
                matched += row["vacancy_id"] in details
                count += 1
                writer.writerow(dict(row, published_at=publication, salary_gross=gross))
    print(f"CSV rows: {count}; joined HH IDs: {matched}; HH source IDs: {len(details)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("projection", type=Path)
    parser.add_argument("hh_archive", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    prepare(args.projection, args.hh_archive, args.output)
