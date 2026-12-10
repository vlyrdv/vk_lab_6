"""Reproduce the HW3 frequency and raw RUB median rules independently of Spark."""

import csv
import gzip
import json
from collections import Counter
from itertools import combinations
from statistics import median


def hw3_top(source, reference_dir):
    counts = [Counter() for _ in range(3)]
    rows = []
    with gzip.open(source, "rt", encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            if row["role"] != "Аналитик":
                continue
            skills = sorted({item.strip().casefold() for item in row["key_skills"].split(";") if item.strip()})
            numbers = [float(row[key]) for key in ("salary_from", "salary_to") if row[key]]
            salary = sum(numbers) / len(numbers) if numbers and row["currency"] == "RUR" else None
            rows.append((set(skills), salary))
            for size, counter in enumerate(counts, 1):
                counter.update(combinations(skills, size))

    with gzip.open(reference_dir / "hw3_pairs.csv.gz", "rt", encoding="utf-8", newline="") as file:
        saved = Counter({(row["skill1"], row["skill2"]): int(row["n"]) for row in csv.DictReader(file)})
    with (reference_dir / "hw3_profiling.json").open() as file:
        profile = json.load(file)[0]
    checks = {
        "vacancies": len(rows) == profile["matched_vacancies"],
        "profiles_by_size": [
            {
                "size": size,
                "unique_match": len(counter) == profile[f"k{size}_unique"],
                "assignments_match": sum(counter.values()) == profile[f"k{size}_total"],
            }
            for size, counter in enumerate(counts, 1)
        ],
        "all_saved_pair_counts_match": saved == counts[1],
    }

    result = []
    for size, counter in enumerate(counts, 1):
        for stack, count in sorted(counter.items(), key=lambda item: (-item[1], item[0]))[:10]:
            wanted = set(stack)
            salaries = [salary for skills, salary in rows if salary is not None and wanted <= skills]
            result.append({
                "stack_size": size,
                "stack": list(stack),
                "hw3_vacancies": count,
                "hw3_salary_count": len(salaries),
                "hw3_reconstructed_raw_median": median(salaries) if len(salaries) >= 30 else None,
            })
    return result, checks
