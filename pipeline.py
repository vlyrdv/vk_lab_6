"""Build and verify the vacancy lakehouse for variant 10."""

import argparse
import csv
import gzip
import json
import os
import sqlite3
from pathlib import Path

import pyarrow as pa
from pyarrow import csv as arrow_csv
from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

from reconcile import hw3_top

ROOT = Path(__file__).resolve().parent
CATALOG = "lake"
BRONZE = "bronze.vacancies"
SILVER = "silver.analyst"
GOLD = "gold.skill_stacks"

@F.udf(T.ArrayType(T.StringType(), containsNull=False))
def normalize_skills(value):
    return sorted({part.strip().casefold() for part in (value or "").split(";") if part.strip()})


def load_bronze(catalog, source):
    opener = gzip.open if source.suffix == ".gz" else open
    with opener(source, "rt", encoding="utf-8-sig", newline="") as stream:
        fields = next(csv.reader(stream))
    schema = pa.schema([(name, pa.string()) for name in fields])
    table = catalog.create_table(BRONZE, schema=schema, properties={"write.format.default": "parquet"})
    count = 0
    with opener(source, "rb") as stream:
        batches = arrow_csv.open_csv(
            stream,
            read_options=arrow_csv.ReadOptions(block_size=32 * 1024 * 1024),
            parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
            convert_options=arrow_csv.ConvertOptions(column_types=schema),
        )
        for batch in batches:
            table.append(pa.Table.from_batches([batch]))
            count += batch.num_rows
    return count


def spark_session(workdir, jars, local):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return (
        SparkSession.builder.appName("HW6 Analyst Lakehouse").master(local)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.jars", jars)
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "jdbc")
        .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{workdir / 'catalog.sqlite'}")
        .config("spark.sql.catalog.lake.jdbc.schema-version", "V0")
        .config("spark.sql.catalog.lake.jdbc.driver", "org.sqlite.JDBC")
        .config("spark.sql.catalog.lake.warehouse", (workdir / "warehouse").as_uri())
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .getOrCreate()
    )


def clean_vacancies(spark):
    bronze = spark.table(f"{CATALOG}.{BRONZE}")
    gross_column = next((name for name in ("salary_gross", "gross") if name in bronze.columns), None)
    if not gross_column:
        raise ValueError("CSV requires salary_gross or gross")

    rows = (
        bronze.filter(F.col("role") == "Аналитик")
        .select(
            F.expr("try_cast(vacancy_id AS BIGINT)").alias("vacancy_id"),
            "role", "area", F.upper(F.trim("currency")).alias("currency"),
            F.trim("salary_from").alias("from_text"), F.trim("salary_to").alias("to_text"),
            F.trim("published_at").alias("date_text"),
            F.lower(F.trim(gross_column)).alias("gross_text"),
            F.col("key_skills").alias("skills_text"),
        )
        .withColumn("salary_from", F.expr("try_cast(nullif(from_text, '') AS DOUBLE)"))
        .withColumn("salary_to", F.expr("try_cast(nullif(to_text, '') AS DOUBLE)"))
        .withColumn("gross", F.expr("""
            CASE WHEN gross_text IN ('true','1','1.0','yes') THEN true
                 WHEN gross_text IN ('false','0','0.0','no') THEN false END
        """))
        .withColumn("published_date_raw", F.expr("""
            CASE WHEN date_text RLIKE '^[0-9]{13}$'
                    THEN to_date(timestamp_millis(try_cast(date_text AS BIGINT)))
                 WHEN date_text RLIKE '^[0-9]{10}$'
                    THEN to_date(timestamp_seconds(try_cast(date_text AS BIGINT)))
                 ELSE try_cast(substr(date_text, 1, 10) AS DATE) END
        """))
        .withColumn("skills", normalize_skills("skills_text"))
        .withColumn("raw_rub", F.when(
            F.col("currency").isin("RUR", "RUB"),
            F.coalesce((F.col("salary_from") + F.col("salary_to")) / 2,
                       F.col("salary_from"), F.col("salary_to")),
        ))
    )

    bad_id = F.col("vacancy_id").isNull() | (F.col("vacancy_id") <= 0)
    bad_date = F.col("published_date_raw").isNull() | (F.col("published_date_raw") > F.current_date())
    bad_bounds = (
        ((F.col("from_text") != "") & F.col("salary_from").isNull())
        | ((F.col("to_text") != "") & F.col("salary_to").isNull())
        | (F.col("salary_from") > F.col("salary_to"))
    )
    unknown_gross = F.col("raw_rub").isNotNull() & F.col("gross").isNull()
    foreign_salary = (
        (~F.coalesce(F.col("currency").isin("RUR", "RUB"), F.lit(False)))
        & (F.col("salary_from").isNotNull() | F.col("salary_to").isNotNull())
    )
    bad_skills = (
        F.expr("exists(split(coalesce(skills_text, ''), ';'), x -> trim(x) <> '')")
        & (F.size("skills") == 0)
    ) | (F.size("skills") != F.size(F.array_distinct("skills"))) | F.expr("exists(skills, x -> x = '')")

    threshold_month = 5_000_000 / 12
    raw = F.col("raw_rub")
    monthly_tax = raw * 0.13 + F.greatest(raw - threshold_month, F.lit(0)) * 0.02
    candidate_net = F.when(F.col("gross"), raw - monthly_tax).otherwise(raw)
    bad_salary_range = (
        raw.isNotNull() & F.col("gross").isNotNull() & ~candidate_net.between(10_000, 2_000_000)
    )

    checks = {
        "bad_id": bad_id,
        "bad_date": bad_date,
        "invalid_date_present": bad_date & (F.col("date_text") != ""),
        "bad_salary_bounds": bad_bounds,
        "unknown_gross": unknown_gross,
        "foreign_salary": foreign_salary,
        "bad_salary_range": bad_salary_range,
        "bad_skills": bad_skills,
    }
    for key, check in checks.items():
        rows = rows.withColumn(key, F.coalesce(check, F.lit(False)))

    rows = (
        rows.withColumn("published_date", F.when(~F.col("bad_date"), F.col("published_date_raw")))
        .withColumn(
            "salary_net_rub",
            F.when(
                ~F.col("bad_salary_bounds") & ~F.col("bad_salary_range") & ~F.col("unknown_gross"),
                F.round(candidate_net, 2),
            ),
        ).persist()
    )
    audit = rows.agg(
        F.count("*").alias("segment_rows"),
        F.countDistinct(F.when(~F.col("bad_id"), F.col("vacancy_id"))).alias("distinct_valid_ids"),
        F.count("published_date").alias("dated_rows"),
        F.count("salary_net_rub").alias("usable_salaries_rub"),
        F.count(F.when(F.col("gross") & F.col("salary_net_rub").isNotNull(), 1)).alias("gross_converted"),
        F.count(F.when(F.size("skills") > 0, 1)).alias("with_skills"),
        *[F.count(F.when(F.col(key), 1)).alias(key) for key in checks],
    ).first().asDict()
    audit["duplicate_valid_ids"] = audit["segment_rows"] - audit["bad_id"] - audit["distinct_valid_ids"]
    if audit["duplicate_valid_ids"] or audit["bad_skills"]:
        raise ValueError(f"Data quality check failed: {audit}")

    clean = rows.filter(~F.col("bad_id")).select(
        "vacancy_id", "role", "area", "currency", "salary_from", "salary_to",
        "gross", "published_date", "skills", "raw_rub", "salary_net_rub",
    )
    clean.createOrReplaceTempView("clean")
    spark.sql(f"""
        CREATE TABLE {CATALOG}.{SILVER}
        USING iceberg PARTITIONED BY (months(published_date))
        TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')
        AS SELECT * FROM clean
    """)
    rows.unpersist()
    return audit


def generate_rollup(spark):
    skills = spark.table(f"{CATALOG}.{SILVER}").where(F.size("skills") > 0)
    singles = skills.select("*", F.posexplode("skills").alias("i", "s1"))
    pairs = singles.select("*", F.posexplode("skills").alias("j", "s2")).where("i < j")
    triples = pairs.select("*", F.posexplode("skills").alias("k", "s3")).where("j < k")
    salary = ["raw_rub", "salary_net_rub"]

    def stack(frame, *columns):
        return frame.select(F.array(*columns).alias("stack"), *salary)

    assignments = stack(singles, "s1").union(stack(pairs, "s1", "s2")).union(stack(triples, "s1", "s2", "s3"))
    return assignments.groupBy("stack").agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net_rub").alias("salary_count"),
        F.median("salary_net_rub").alias("net_median"),
        F.count("raw_rub").alias("raw_count"),
        F.median("raw_rub").alias("raw_median"),
    ).withColumn("stack_size", F.size("stack")).persist()


def version(rollup, threshold):
    return rollup.select(
        "stack_size", "stack", "vacancies", "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("net_median")).alias("median_net_rub"),
    )


def top10(frame):
    order = Window.partitionBy("stack_size").orderBy(F.desc("vacancies"), F.asc("stack"))
    return frame.withColumn("rank", F.row_number().over(order)).where(F.col("rank") <= 10).orderBy("stack_size", "rank")


def rows_as_dicts(frame):
    return [row.asDict(recursive=True) for row in frame.collect()]


def inspect_versions(spark, target, rollup, baseline, reference_dir):
    old = spark.sql(f"SELECT * FROM {target} VERSION AS OF 'hw3'")
    current = spark.table(target)
    joined = old.alias("a").join(current.alias("b"), ["stack_size", "stack"], "full")
    stats = rows_as_dicts(joined.groupBy("stack_size").agg(
        F.count("*").alias("stacks"),
        F.count("a.median_net_rub").alias("medians_at_30"),
        F.count("b.median_net_rub").alias("medians_at_10"),
        F.count(F.when(F.col("a.median_net_rub").isNull() & F.col("b.median_net_rub").isNotNull(), 1))
        .alias("new_medians"),
        F.count(F.when(
            ~F.col("a.vacancies").eqNullSafe(F.col("b.vacancies"))
            | ~F.col("a.salary_count").eqNullSafe(F.col("b.salary_count")), 1,
        )).alias("different_counts"),
        F.count(F.when(
            F.col("a.median_net_rub").isNotNull() & ~F.col("a.median_net_rub").eqNullSafe(F.col("b.median_net_rub")), 1,
        )).alias("changed_existing_medians"),
        F.count(F.when(
            F.col("b.median_net_rub").isNotNull() != (F.col("b.salary_count") >= 10), 1,
        )).alias("invalid_new_threshold"),
        F.count(F.when(
            F.col("a.median_net_rub").isNotNull() != (F.col("a.salary_count") >= 30), 1,
        )).alias("invalid_old_threshold"),
    ).orderBy("stack_size"))
    assert all(not any(row[key] for key in (
        "different_counts", "changed_existing_medians", "invalid_new_threshold", "invalid_old_threshold",
    )) for row in stats), stats

    top = rows_as_dicts(
        top10(current)
        .join(old.select("stack_size", "stack", F.col("median_net_rub").alias("median_net_at_30")),
              ["stack_size", "stack"])
        .join(rollup.select("stack_size", "stack", "raw_count", "raw_median"), ["stack_size", "stack"])
        .orderBy("stack_size", "rank")
    )
    by_key = {(row["stack_size"], tuple(row["stack"])): row for row in baseline}
    published = json.loads((reference_dir / "hw3_analysis.json").read_text(encoding="utf-8"))
    saved_top = {
        (int(size), tuple(row["skills"])): row["n"]
        for size, entries in published["top_global"].items() for row in entries
    }
    saved_lifts = {
        (int(size), tuple(row["skills"])): row
        for size, groups in published["lifts"].items()
        for direction in ("up", "down") for row in groups[direction]
    }
    lift_keys = [(size, list(stack)) for size, stack in saved_lifts]
    lift_df = spark.createDataFrame(lift_keys, "stack_size INT, stack ARRAY<STRING>")
    lift_rows = rows_as_dicts(rollup.join(F.broadcast(lift_df), ["stack_size", "stack"]))
    matching_lifts = sum(
        row["raw_count"] == saved_lifts[(row["stack_size"], tuple(row["stack"]))]["n_salary"]
        and round(row["raw_median"]) == saved_lifts[(row["stack_size"], tuple(row["stack"]))]["median_rub"]
        for row in lift_rows
    )
    for row in top:
        key = (row["stack_size"], tuple(row["stack"]))
        expected = by_key.get(key, {})
        row["hw3_published_vacancies"] = saved_top.get(key)
        row.update({name: value for name, value in expected.items() if name.startswith("hw3_")})
        if row["raw_count"] < 30:
            row["raw_median"] = None
    return stats, top, {
        "published_top10_counts_matched": sum(row["vacancies"] == row["hw3_published_vacancies"] for row in top),
        "recomputed_top10_raw_medians_matched": sum(
            "hw3_reconstructed_raw_median" in row
            and row["raw_median"] == row["hw3_reconstructed_raw_median"]
            and row["raw_count"] == row["hw3_salary_count"] for row in top
        ),
        "saved_hw3_pairs_and_triples_salary_values_matched": matching_lifts,
        "saved_hw3_pairs_and_triples_salary_values_total": len(saved_lifts),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=ROOT / "data/vacancies.csv.gz")
    parser.add_argument("--reference", type=Path, default=ROOT / "reference")
    parser.add_argument("--reference-projection", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="New directory for catalogue, tables and evidence")
    parser.add_argument("--jars", required=True, help="Comma-separated paths to Iceberg and SQLite JDBC JARs")
    parser.add_argument("--master", default="local[4]")
    args = parser.parse_args()
    workdir = args.output.resolve()
    workdir.mkdir(parents=True, exist_ok=False)
    warehouse = workdir / "warehouse"
    warehouse.mkdir()
    evidence = workdir / "evidence"
    evidence.mkdir()
    with sqlite3.connect(workdir / "catalog.sqlite") as db:
        db.execute("PRAGMA journal_mode=WAL")
    catalog = SqlCatalog(
        CATALOG, uri=f"sqlite:///{workdir / 'catalog.sqlite'}", warehouse=warehouse.as_uri(),
    )
    for name in ("bronze", "silver", "gold"):
        catalog.create_namespace(name)

    bronze_rows = load_bronze(catalog, args.csv)
    print(f"Bronze: {bronze_rows} rows", flush=True)
    baseline, checks = hw3_top(args.reference_projection or args.csv, args.reference)
    spark = spark_session(workdir, args.jars, args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        assert spark.table(f"{CATALOG}.{BRONZE}").count() == bronze_rows
        assert all(field.dataType == T.StringType() for field in spark.table(f"{CATALOG}.{BRONZE}").schema)
        quality = clean_vacancies(spark)
        print(f"Silver: {quality}", flush=True)

        rollup = generate_rollup(spark)
        target = f"{CATALOG}.{GOLD}"
        version(rollup, 30).writeTo(target).using("iceberg").tableProperty("format-version", "2").create()
        gold = catalog.load_table(GOLD)
        first_snapshot = gold.current_snapshot().snapshot_id
        spark.sql(f"ALTER TABLE {target} CREATE TAG hw3 AS OF VERSION {first_snapshot}")
        version(rollup, 10).writeTo(target).overwrite(F.lit(True))

        gold = catalog.load_table(GOLD)
        tagged_count = sum(task.file.record_count for task in gold.scan(snapshot_id=first_snapshot).plan_files())
        assert gold.current_snapshot().snapshot_id != first_snapshot
        assert gold.snapshot_by_name("hw3").snapshot_id == first_snapshot
        stats, top, extra = inspect_versions(spark, target, rollup, baseline, args.reference)
        assert tagged_count == sum(row["stacks"] for row in stats)
        tables = {
            "history": rows_as_dicts(spark.sql(f"SELECT * FROM {target}.history ORDER BY made_current_at")),
            "snapshots": rows_as_dicts(spark.sql(f"SELECT committed_at, snapshot_id, parent_id, operation FROM {target}.snapshots ORDER BY committed_at")),
            "refs": rows_as_dicts(spark.sql(f"SELECT name, type, snapshot_id FROM {target}.refs ORDER BY name")),
            "silver_partitions": rows_as_dicts(spark.sql(f"SELECT partition, record_count, file_count FROM {CATALOG}.{SILVER}.partitions ORDER BY partition")),
        }
        report = {
            "bronze_rows": bronze_rows, "quality": quality, "hw3": {**checks, **extra},
            "pyiceberg_tagged_scan_rows": tagged_count, "version_comparison": stats, **tables,
        }
        (evidence / "run.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n")
        with (evidence / "top10.csv").open("w", newline="", encoding="utf-8") as file:
            fields = [
                "stack_size", "rank", "stack", "vacancies", "hw3_published_vacancies", "hw3_vacancies",
                "raw_count", "hw3_salary_count", "raw_median", "hw3_reconstructed_raw_median",
                "salary_count", "median_net_at_30", "median_net_rub",
            ]
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(dict(row, stack=json.dumps(row["stack"], ensure_ascii=False)) for row in top)
        for key in ("snapshots", "refs", "silver_partitions"):
            print(f"{key}: {tables[key]}", flush=True)
        print(f"Versions: {stats}", flush=True)
        print(f"HW3: {report['hw3']}", flush=True)
    finally:
        spark.stop()
        catalog.engine.dispose()
    with sqlite3.connect(workdir / "catalog.sqlite") as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")


if __name__ == "__main__":
    main()
