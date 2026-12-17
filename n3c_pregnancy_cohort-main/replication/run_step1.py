"""Run the unmodified N3C HIPPS Step 1 functions on OMOP vocabulary only.

No patient-level tables are queried. PostgreSQL operations are read-only.
"""
import os
import sys
import importlib.util
from pathlib import Path
from getpass import getpass

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
import psycopg
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, StringType

PROJECT_DIR = Path(__file__).resolve().parent.parent
HOST = "ohdsicdmdb.postgres.database.azure.com"
PORT = 5432
DATABASE = "tufts"
DB_USER = "dbadmin"  # Or an authorized read-only account


def load_original_step1():
    path = PROJECT_DIR / "1_Map_external_concepts_to_standard_OMOP_concepts.py"
    if not path.is_file():
        raise FileNotFoundError(path)
    spec = importlib.util.spec_from_file_location("hipps_step1_original", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    excel_path = PROJECT_DIR / "Matcho_concepts.xlsx"
    if not excel_path.is_file():
        raise FileNotFoundError(excel_path)

    original = load_original_step1()
    excel = pd.read_excel(excel_path)
    if not {"concept_id", "category"}.issubset(excel.columns):
        raise ValueError("Expected Excel columns: concept_id and category")
    excel["concept_id"] = pd.to_numeric(excel["concept_id"], errors="coerce")
    excel = excel.dropna(subset=["concept_id"]).copy()
    excel["concept_id"] = excel["concept_id"].astype("int64")
    input_ids = [int(x) for x in excel["concept_id"].unique()]

    print("Original Excel rows:", len(excel))
    print("Unique Concept IDs:", len(input_ids))

    password = getpass("PostgreSQL password: ")
    try:
        # Read-only, prevents unintended writes in this connection.
        with psycopg.connect(
            host=HOST, port=PORT, dbname=DATABASE, user=DB_USER,
            password=password, sslmode="require", connect_timeout=10,
            options="-c default_transaction_read_only=on"
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT concept_id, concept_name, standard_concept
                    FROM dbo.concept
                    WHERE concept_id = ANY(%s::bigint[])
                """, (input_ids,))
                source_rows = cur.fetchall()

            nonstandard_ids = [int(r[0]) for r in source_rows if r[2] is None]
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT concept_id_1, concept_id_2, relationship_id
                    FROM dbo.concept_relationship
                    WHERE concept_id_1 = ANY(%s::bigint[])
                      AND relationship_id = 'Maps to'
                """, (nonstandard_ids,))
                relationship_rows = cur.fetchall()

            target_ids = list({int(r[1]) for r in relationship_rows})
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT concept_id, concept_name, standard_concept
                    FROM dbo.concept
                    WHERE concept_id = ANY(%s::bigint[])
                """, (target_ids,))
                target_rows = cur.fetchall()
    finally:
        del password

    print("Concepts found in database:", len(source_rows))
    print("Non-standard concepts to map:", len(nonstandard_ids))
    print("Maps to relationships:", len(relationship_rows))

    spark = (SparkSession.builder.master("local[2]")
             .appName("HIPPS_Step1_Replication").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        matcho_schema = StructType([
            StructField("concept_id", LongType(), True),
            StructField("category", StringType(), True),
        ])
        concept_schema = StructType([
            StructField("concept_id", LongType(), True),
            StructField("concept_name", StringType(), True),
            StructField("standard_concept", StringType(), True),
        ])
        relationship_schema = StructType([
            StructField("concept_id_1", LongType(), True),
            StructField("concept_id_2", LongType(), True),
            StructField("relationship_id", StringType(), True),
        ])
        matcho_spark = spark.createDataFrame(
            [(int(r.concept_id), str(r.category))
             for r in excel[["concept_id", "category"]].itertuples(index=False)],
            matcho_schema,
        )
        all_concepts = {int(r[0]): r for r in source_rows + target_rows}
        concept_spark = spark.createDataFrame(list(all_concepts.values()), concept_schema)
        relationship_spark = spark.createDataFrame(relationship_rows, relationship_schema)

        matched = original.concepts_in_enclave(matcho_spark, concept_spark)
        standard = original.filter_standard(matched)
        non_standard = original.filter_non_standard(matched)
        mapped = original.map_to_standard(non_standard, relationship_spark)
        mapped_standard = original.get_standard_columns(mapped, concept_spark)
        result = original.combine_tables(mapped_standard, standard)

        original_count = result.count()
        distinct_rows = result.distinct().count()
        unique_ids = result.select("concept_id").distinct().count()
        missing = len(set(input_ids) - {int(r[0]) for r in source_rows})

        print("\n===== STEP 1 RESULTS =====")
        print("Original output rows:", original_count)
        print("After removing exact duplicates:", distinct_rows)
        print("Unique standard Concept IDs:", unique_ids)
        print("Input IDs missing from vocabulary:", missing)
        result.show(20, truncate=False)

        # Save only the small, non-patient OMOP vocabulary result locally.
        # No PostgreSQL table or column is created or modified.
        output_dir = PROJECT_DIR / "replication" / "outputs"
        output_dir.mkdir(parents=True, exist_ok=True)

        original_csv = output_dir / "step1_original.csv"
        unique_csv = output_dir / "step1_unique.csv"
        result.toPandas().to_csv(original_csv, index=False, encoding="utf-8-sig")
        result.distinct().toPandas().to_csv(unique_csv, index=False, encoding="utf-8-sig")

        print("\n===== SAVED FILES =====")
        print("Original mapping CSV:", original_csv)
        print("Exact-deduplicated CSV:", unique_csv)
        print("\nExpected previous Notebook results: 280 / 256 / 249")
        if (original_count, distinct_rows, unique_ids) != (280, 256, 249):
            print("NOTE: Outputs differ; check input files and vocabulary version.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
