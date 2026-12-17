"""Launch with: python run_step2.py

HIPPS Step 2 runner: reuse the original upstream functions as much as possible.

Prerequisites:
  - Step 1 output at replication/outputs/step1_unique.csv
  - PostgreSQL JDBC jar at the configured path (or PG_JDBC_JAR env override)

This reads mhf patient tables and dbo.concept through Spark JDBC.
No database writes; exports only concept-level aggregate tables to replication/outputs.
Please confirm applicable small-cell disclosure rules before running exports.
"""

import os
import sys
import importlib.util
from pathlib import Path
from getpass import getpass

# Must be set before initializing Spark on Windows.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType, StructField, StructType

PROJECT_DIR = Path(__file__).resolve().parent.parent
STEP1_CSV = PROJECT_DIR / "replication" / "outputs" / "step1_unique.csv"
HOST = "ohdsicdmdb.postgres.database.azure.com"
PORT = 5432
DATABASE = "tufts"
DB_USER = os.environ.get("HIPPS_DB_USER", "dbadmin")


def load_upstream():
    script = PROJECT_DIR / "2_Get_concept_prevalence_and_specificity_in_preg_women.py"
    if not script.is_file():
        raise FileNotFoundError(f"Original Step 2 script not found: {script}")
    spec = importlib.util.spec_from_file_location("hipps_step2_original", str(script))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fixed_persons_without_concepts(person, pregnancy_person_ids):
    """Necessary source fix: upstream drops has_concept before checking it is null.

    The left_anti join implements its documented intent without modifying the
    upstream script. Birth-date construction mirrors upstream source exactly.
    """
    controls = person.join(
        pregnancy_person_ids.select("person_id").distinct(),
        "person_id", "left_anti"
    )
    controls = controls.withColumn(
        "day", F.when(F.col("day_of_birth").isNull(), 1).otherwise(F.col("day_of_birth"))
    )
    controls = controls.withColumn(
        "date_of_birth",
        F.concat_ws("-", F.col("year_of_birth"), F.col("month_of_birth"), F.col("day")).cast("date")
    )
    return controls.select("person_id", "gender_concept_name", "date_of_birth")


def main():
    if not STEP1_CSV.is_file():
        raise FileNotFoundError(
            f"Step 1 output missing: {STEP1_CSV}\n"
            "Run the CSV-saving version of replication/run_step1.py first."
        )

    default_jar = r"C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar"
    jar = os.environ.get("PG_JDBC_JAR", default_jar).strip().strip('"')
    if not jar or not Path(jar).is_file():
        raise FileNotFoundError(
            f"PostgreSQL JDBC driver not found: {jar}\n"
            "Update default_jar in this script or set PG_JDBC_JAR."
        )

    step1 = pd.read_csv(STEP1_CSV, usecols=["concept_id"])
    ids = pd.to_numeric(step1["concept_id"], errors="coerce").dropna().astype("int64").unique()
    print("Step 1 unique standard concept IDs:", len(ids))
    if len(ids) == 0:
        raise ValueError("Step 1 CSV contains no valid concept_id")

    upstream = load_upstream()
    print("PostgreSQL JDBC JAR:", jar)
    spark = (SparkSession.builder.master("local[2]")
             .appName("HIPPS_Step2")
             .config("spark.driver.extraClassPath", str(Path(jar).resolve()))
             .config("spark.executor.extraClassPath", str(Path(jar).resolve()))
             .config("spark.driver.memory", "4g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    password = getpass("PostgreSQL password for Spark JDBC: ")
    jdbc_url = f"jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require"
    options = {
        "url": jdbc_url,
        "user": DB_USER,
        "password": password,
        "driver": "org.postgresql.Driver",
        "fetchsize": "1000",
        "sessionInitStatement": "SET default_transaction_read_only = on",
    }

    def read_sql(sql):
        return (spark.read.format("jdbc")
                .options(**options)
                .option("dbtable", f"({sql.strip()}) AS hipps_source")
                .load())

    try:
        # DataFrame aliases only: no underlying PostgreSQL schemas or columns changed.
        # Names in the SELECTs satisfy columns used by the original Step 2 functions.
        person = read_sql("""
            SELECT p.person_id, UPPER(g.concept_name) AS gender_concept_name,
                   p.year_of_birth, p.month_of_birth, p.day_of_birth
            FROM mhf.person p
            LEFT JOIN dbo.concept g ON g.concept_id = p.gender_concept_id
        """)
        observation = read_sql("""
            SELECT t.person_id, t.observation_concept_id,
                   c.concept_name AS observation_concept_name, t.observation_date
            FROM mhf.observation t
            LEFT JOIN dbo.concept c ON c.concept_id = t.observation_concept_id
        """)
        measurement = read_sql("""
            SELECT t.person_id, t.measurement_concept_id,
                   c.concept_name AS measurement_concept_name, t.measurement_date
            FROM mhf.measurement t
            LEFT JOIN dbo.concept c ON c.concept_id = t.measurement_concept_id
        """)
        procedure_occurrence = read_sql("""
            SELECT t.person_id, t.procedure_concept_id,
                   c.concept_name AS procedure_concept_name, t.procedure_date
            FROM mhf.procedure_occurrence t
            LEFT JOIN dbo.concept c ON c.concept_id = t.procedure_concept_id
        """)
        condition_occurrence = read_sql("""
            SELECT t.person_id, t.condition_concept_id,
                   c.concept_name AS condition_concept_name, t.condition_start_date
            FROM mhf.condition_occurrence t
            LEFT JOIN dbo.concept c ON c.concept_id = t.condition_concept_id
        """)
        drug_exposure = read_sql("""
            SELECT t.person_id, t.drug_exposure_id, t.drug_concept_id,
                   c.concept_name AS drug_concept_name, t.drug_exposure_start_date
            FROM mhf.drug_exposure t
            LEFT JOIN dbo.concept c ON c.concept_id = t.drug_concept_id
        """)

        # Prepare original match concepts as a Spark table, not as a SQL rewrite.
        matcho_concepts = spark.createDataFrame(
            [(int(i),) for i in ids],
            StructType([StructField("concept_id", LongType(), False)])
        )

        # Source correction in an input adapter only:
        # upstream mistakenly joins pregnancy concept_id to drug_exposure_id;
        # temporarily expose drug_concept_id under that column name for the match.
        drug_for_match = (drug_exposure.drop("drug_exposure_id")
                          .withColumn("drug_exposure_id", F.col("drug_concept_id")))

        print("Calling original Step 2 functions (this can be resource-intensive)...")
        pregnancy_ids = upstream.filter_to_persons_with_concepts(
            procedure_occurrence, measurement, observation, condition_occurrence,
            drug_for_match, matcho_concepts
        )
        pregnancy_persons = upstream.persons_with_concepts(person, pregnancy_ids)
        cases_all = upstream.get_all_concepts(
            pregnancy_persons, observation, measurement, procedure_occurrence,
            condition_occurrence, drug_exposure
        )
        cases_age = upstream.filter_to_women_of_reproductive_age(cases_all)
        controls_persons = fixed_persons_without_concepts(person, pregnancy_ids)
        case_counts = upstream.get_count_and_proportion(cases_age)
        frequent = upstream.filter_to_frequent_concepts(case_counts)
        # The upstream get_frequent_concepts implementation omits its declared
        # frequent-concept filter. We preserve it to avoid silently changing code.
        control_events = upstream.get_frequent_concepts(
            frequent, controls_persons, observation, measurement,
            procedure_occurrence, condition_occurrence, drug_exposure
        )
        control_counts = upstream.get_count_and_proportion_for_controls(control_events)
        combined = upstream.count_and_proportion_all(control_counts, frequent, control_events)
        specific = upstream.highly_specific_table(combined)

        print("\n===== STEP 2 SUMMARY =====")
        # Only aggregate counts are printed; no person-level rows are displayed or saved.
        print("Frequent concept rows:", frequent.count())
        print("Highly specific concept rows:", specific.count())
        print("Output columns:", specific.columns)
        # Export only concept-level aggregate results. There are no person IDs
        # in these three tables. The researcher is responsible for any
        # institution-specific small-cell disclosure restrictions.
        output_dir = PROJECT_DIR / "replication" / "outputs"
        output_dir.mkdir(parents=True, exist_ok=True)
        exports = [
            ("step2_frequent_concepts.csv", frequent),
            ("step2_combined_prevalence.csv", combined),
            ("step2_highly_specific.csv", specific),
        ]
        print("\n===== SAVED STEP 2 FILES =====")
        for filename, frame in exports:
            destination = output_dir / filename
            # These are concept-level aggregates, not patient-level events.
            # Preserve the schema and write headers even for 0-row output.
            frame.toPandas().to_csv(destination, index=False, encoding="utf-8-sig")
            print(f"{destination} ({destination.stat().st_size:,} bytes)")
        print("No patient-level rows exported and no database writes performed.")
        print("Review disclosure/small-cell policy before sharing the CSVs.")
    finally:
        options.pop("password", None)
        del password
        spark.stop()


if __name__ == "__main__":
    main()
