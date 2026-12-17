"""HIPPS Step 3 runner for Windows / PostgreSQL OMOP CDM.

Usage (from replication/):
    python run_step3.py --check-only     # validate Excel/JDBC/database metadata
    python run_step3.py                  # run original HIP Step 3 and save outputs

Upstream algorithm is imported unchanged. PostgreSQL access is SELECT-only and
read-only. This runner does not consume Step 2's highly-specific concept table:
the upstream Step 3 specifically uses HIP_concepts.xlsx.

IMPORTANT: Output contains person_id + inferred episode dates. Treat it as
patient-level data, even when it comes from a synthetic database.
"""

import argparse
import importlib.util
import json
import os
import sys
import time
from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path

# Windows Python-worker alignment must precede Spark initialization.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F

PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = Path(__file__).resolve().parent / "outputs"
HOST = os.environ.get("HIPPS_DB_HOST", "ohdsicdmdb.postgres.database.azure.com")
PORT = int(os.environ.get("HIPPS_DB_PORT", "5432"))
DATABASE = os.environ.get("HIPPS_DB_NAME", "tufts")
DB_USER = os.environ.get("HIPPS_DB_USER", "dbadmin")
CLINICAL_SCHEMA = "mhf"
VOCAB_SCHEMA = "dbo"
JDBC_JAR = Path(os.environ.get(
    "PG_JDBC_JAR", r"C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar"
).strip('"'))
UPSTREAM_PATH = PROJECT_DIR / "3_Define_pregnancy_episodes_with_HIP_algorithm.py"


def load_original():
    spec = importlib.util.spec_from_file_location("hipps_step3_original", UPSTREAM_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_excel(spark, filename, required_cols):
    path = PROJECT_DIR / filename
    if not path.is_file():
        raise FileNotFoundError(f"Missing upstream Excel file: {path}")
    pdf = pd.read_excel(path)
    missing = sorted(set(required_cols) - set(pdf.columns))
    if missing:
        raise ValueError(f"{filename} missing required columns: {missing}")
    print(f"Excel: {filename}: {len(pdf)} records; {pdf.columns.tolist()}")
    # Replace pandas NaNs with None so Spark can infer nullable types.
    pdf = pdf.astype(object).where(pd.notna(pdf), None)
    return spark.createDataFrame(pdf)


def validate_files():
    for filename in [
        "HIP_concepts.xlsx", "Matcho_outcome_limits.xlsx",
        "Matcho_term_durations.xlsx",
        UPSTREAM_PATH.name,
    ]:
        p = PROJECT_DIR / filename
        if not p.is_file():
            raise FileNotFoundError(f"Required file not found: {p}")
    if not JDBC_JAR.is_file():
        raise FileNotFoundError(f"PostgreSQL JDBC JAR not found: {JDBC_JAR}")


def main():
    parser = argparse.ArgumentParser(description="Run original HIPPS Step 3 (HIP)")
    parser.add_argument("--check-only", action="store_true",
                        help="Check inputs and PostgreSQL metadata; do not process patient rows")
    parser.add_argument("--no-export-episodes", action="store_true",
                        help="Compute summary only; do not save patient-level episodes")
    parser.add_argument("--driver-memory", default="8g",
                        help="Spark Java driver heap size, default: 8g")
    args = parser.parse_args()

    validate_files()
    print("Original algorithm:", UPSTREAM_PATH)
    print("PostgreSQL:", f"{HOST}/{DATABASE}")
    print("Clinical schema:", CLINICAL_SCHEMA, "| Vocabulary schema:", VOCAB_SCHEMA)
    print("JDBC JAR:", JDBC_JAR)

    spark = (SparkSession.builder.master("local[2]")
             .appName("HIPPS_Step3_HIP")
             .config("spark.driver.extraClassPath", str(JDBC_JAR.resolve()))
             .config("spark.executor.extraClassPath", str(JDBC_JAR.resolve()))
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    options = None
    try:
        password = getpass("PostgreSQL password for Spark JDBC: ")
        options = {
            "url": f"jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require",
            "user": DB_USER,
            "password": password,
            "driver": "org.postgresql.Driver",
            "fetchsize": "1000",
            "sessionInitStatement": "SET default_transaction_read_only = on",
        }
        del password

        def read_sql(sql):
            return (spark.read.format("jdbc")
                    .options(**options)
                    .option("dbtable", f"({sql.strip().rstrip(';')}) AS hipps_source")
                    .load())

        # Small information_schema SELECT; never modify the database.
        schema_info = read_sql("""
            SELECT table_name, column_name
            FROM information_schema.columns
            WHERE table_schema = 'mhf'
              AND table_name IN (
                'person', 'condition_occurrence', 'procedure_occurrence',
                'measurement', 'observation'
              )
        """)
        colsets = {}
        for row in schema_info.collect():
            colsets.setdefault(row["table_name"], set()).add(row["column_name"])
        expected = {
            "person": {"person_id", "gender_concept_id", "race_concept_id",
                       "ethnicity_concept_id", "year_of_birth"},
            "condition_occurrence": {"person_id", "condition_concept_id", "condition_start_date"},
            "procedure_occurrence": {"person_id", "procedure_concept_id", "procedure_date"},
            "measurement": {"person_id", "measurement_concept_id", "measurement_date", "value_as_number"},
            "observation": {"person_id", "observation_concept_id", "observation_date", "value_as_number"},
        }
        for name, required in expected.items():
            missing = required - colsets.get(name, set())
            if missing:
                raise ValueError(f"{CLINICAL_SCHEMA}.{name} lacks required column(s): {sorted(missing)}")
            print(f"Schema OK: mhf.{name}")

        # For N3C's data_partner_id, preserve the column when present. On a
        # single-site OMOP dataset without it, use an explicitly labelled
        # synthetic source tag for the runner's intermediate Spark DataFrames.
        # This is NOT a genuine N3C data partner ID or a database update.
        proxy_used = []
        def partner_sql(table, alias="t"):
            if "data_partner_id" in colsets[table]:
                return f"CAST({alias}.data_partner_id AS VARCHAR) AS data_partner_id"
            proxy_used.append(table)
            return "CAST('mhf_SINGLE_SITE_PROXY' AS VARCHAR) AS data_partner_id"

        upstream = load_original()
        hip_concepts = load_excel(spark, "HIP_concepts.xlsx",
                                  ["concept_id", "concept_name", "category", "gest_value"])
        # Spark 4.x requires integer day offsets for date_sub(). In this
        # supplied HIP_concepts.xlsx, all non-null gest_value entries are
        # whole-number gestational weeks; pandas otherwise infers DOUBLE.
        # A source-level cast here propagates through upstream gest_week,
        # max_gest_week/min_gest_week and their *7 day calculations.
        # This changes Spark input types only; the Excel/database are untouched.
        hip_concepts = hip_concepts.withColumn(
            "gest_value", F.col("gest_value").cast("int")
        )
        print("HIP gest_value Spark type:",
              hip_concepts.schema["gest_value"].dataType.simpleString())
        outcome_limits = load_excel(spark, "Matcho_outcome_limits.xlsx",
                                    ["first_preg_category", "outcome_preg_category", "min_days"])
        term_durations = load_excel(spark, "Matcho_term_durations.xlsx",
                                    ["category", "max_term", "min_term", "retry"])
        # Spark 4.x requires INT (not BIGINT) as the day offset in date_sub().
        # Pandas infers Excel integer fields as int64 -> Spark BIGINT by default.
        # This adapter changes only Spark input column types, never source data.
        for col_name in ("max_term", "min_term", "retry"):
            term_durations = term_durations.withColumn(
                col_name, F.col(col_name).cast("int")
            )
        print("Term-duration Spark types:",
              {k: term_durations.schema[k].dataType.simpleString()
               for k in ("max_term", "min_term", "retry")})

        if args.check_only:
            for table in ["measurement", "observation", "procedure_occurrence", "condition_occurrence"]:
                print("data_partner_id", table,
                      "PRESENT" if "data_partner_id" in colsets[table] else "MISSING (runner uses proxy)")
            print("\nCHECK COMPLETE: no patient records processed or exported.")
            print("Original Step 3 restricts visits to (2018-01-01, 2022-04-07].")
            return

        person = read_sql("""
            SELECT p.person_id, p.year_of_birth,
                   UPPER(g.concept_name) AS gender_concept_name,
                   r.concept_name AS race_concept_name,
                   e.concept_name AS ethnicity_concept_name
            FROM mhf.person p
            LEFT JOIN dbo.concept g ON g.concept_id = p.gender_concept_id
            LEFT JOIN dbo.concept r ON r.concept_id = p.race_concept_id
            LEFT JOIN dbo.concept e ON e.concept_id = p.ethnicity_concept_id
        """)
        measurement = read_sql(f"""
            SELECT t.person_id, t.measurement_concept_id,
                   c.concept_name AS measurement_concept_name,
                   t.measurement_date, t.value_as_number,
                   {partner_sql('measurement')}
            FROM mhf.measurement t
            LEFT JOIN dbo.concept c ON c.concept_id = t.measurement_concept_id
        """)
        observation = read_sql(f"""
            SELECT t.person_id, t.observation_concept_id,
                   c.concept_name AS observation_concept_name,
                   t.observation_date, t.value_as_number,
                   {partner_sql('observation')}
            FROM mhf.observation t
            LEFT JOIN dbo.concept c ON c.concept_id = t.observation_concept_id
        """)
        procedure_occurrence = read_sql(f"""
            SELECT t.person_id, t.procedure_concept_id,
                   c.concept_name AS procedure_concept_name,
                   t.procedure_date, {partner_sql('procedure_occurrence')}
            FROM mhf.procedure_occurrence t
            LEFT JOIN dbo.concept c ON c.concept_id = t.procedure_concept_id
        """)
        condition_occurrence = read_sql(f"""
            SELECT t.person_id, t.condition_concept_id,
                   c.concept_name AS condition_concept_name,
                   t.condition_start_date, {partner_sql('condition_occurrence')}
            FROM mhf.condition_occurrence t
            LEFT JOIN dbo.concept c ON c.concept_id = t.condition_concept_id
        """)
        if proxy_used:
            print("WARNING: Missing real data_partner_id in:", ", ".join(proxy_used))
            print("Using label mhf_SINGLE_SITE_PROXY; this is a source-adapter assumption,")
            print("not a true site identifier. Database values are unchanged.")

        # localCheckpoint(eager=True) materializes each small, reused result and
        # truncates its increasingly deep Spark logical plan. The original HIP
        # functions and decision thresholds remain unchanged. Unlike reliable
        # checkpoint(), this does NOT create a persistent checkpoint dataset.
        # Local checkpoints are not fault-tolerant: rerun Step 3 after a worker
        # failure. They can use Spark executor memory/local temporary storage.
        def boundary(frame, label):
            started = time.monotonic()
            print(f"[PLAN BOUNDARY] Materializing {label}...", flush=True)
            result = frame.localCheckpoint(eager=True)
            print(f"[PLAN BOUNDARY] {label} ready in {time.monotonic()-started:.1f}s", flush=True)
            return result

        print("\n===== ORIGINAL STEP 3: HIP =====")
        print("Initializing cohort; original visit-date window: (2018-01-01, 2022-04-07]")
        initial = upstream.initial_pregnant_cohort(
            procedure_occurrence, measurement, observation, condition_occurrence,
            hip_concepts, person
        )
        initial_rows = initial.count()
        print("Initial pregnancy-related event rows:", initial_rows)
        if initial_rows == 0:
            raise RuntimeError(
                "No records passed the original Step 3's gender/birth-year/date/concept filters. "
                "Do not change original cutoffs without recording a methodological deviation."
            )
        initial = boundary(initial, "initial cohort")

        # Reproduce the ordered function calls in the original source main().
        sb_visits = upstream.stillbirth_visits(initial)
        sb_temp = upstream.stillbirth_temp(sb_visits)
        sb = boundary(upstream.final_stillbirth_visits(sb_temp, sb_visits, outcome_limits), "stillbirth events")

        lb_visits = upstream.livebirth_visits(initial)
        lb_temp = upstream.livebirth_temp(lb_visits)
        lb = boundary(upstream.final_livebirth_visits(lb_temp, lb_visits, outcome_limits), "livebirth events")

        ect_visits = upstream.ectopic_visits(initial)
        ect_temp = upstream.ectopic_temp(ect_visits)
        ect = boundary(upstream.final_ectopic_visits(ect_temp, ect_visits, outcome_limits), "ectopic events")

        deliv_visits = upstream.delivery_visits(initial)
        deliv_temp = upstream.delivery_temp(deliv_visits)
        deliv = boundary(upstream.final_delivery_visits(deliv_temp, deliv_visits, outcome_limits), "delivery events")

        ab_visits = upstream.abortion_visits(initial)
        ab_temp = upstream.abortion_temp(ab_visits)
        ab = boundary(upstream.final_abortion_visits(ab_temp, ab_visits, outcome_limits), "abortion events")

        gest_visits = upstream.gestation_visits(initial)
        gest_eps = upstream.gestation_episodes(gest_visits)
        gest_ranges = boundary(upstream.get_min_max_gestation(gest_eps), "gestation ranges")
        # Defensive Spark 4 compatibility at the boundary of add_gestation:
        # its upstream date_sub() calls derive days by multiplying these
        # week columns by 7. Keep their types INT, not DOUBLE/BIGINT.
        for week_col in ("min_gest_week", "max_gest_week"):
            gest_ranges = gest_ranges.withColumn(
                week_col, F.col(week_col).cast("int")
            )
        print("Gestation-range Spark types:",
              {col: gest_ranges.schema[col].dataType.simpleString()
               for col in ("min_gest_week", "max_gest_week")})

        added_sb = boundary(upstream.add_stillbirth(sb, lb, outcome_limits), "merged stillbirth/livebirth")
        added_ect = boundary(upstream.add_ectopic(added_sb, outcome_limits, ect), "merged ectopic")
        added_ab = boundary(upstream.add_abortion(added_ect, outcome_limits, ab), "merged abortion")
        added_delivery = boundary(upstream.add_delivery(added_ab, outcome_limits, deliv), "merged delivery")
        calculated_start = boundary(upstream.calculate_start(added_delivery, term_durations), "calculated start dates")
        added_gest = boundary(upstream.add_gestation(calculated_start, gest_ranges), "merged gestation")
        cleaned = boundary(upstream.clean_episodes(added_gest), "clean episodes")
        nonoverlap = boundary(upstream.remove_overlaps(cleaned), "non-overlapping episodes")
        final_eps = boundary(upstream.final_episodes(nonoverlap), "final episodes")
        hip_episodes = boundary(upstream.final_episodes_with_length(final_eps, gest_visits), "final episodes with length")

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        # The summary is non-person-row output but may contain small-cell counts.
        summary_pdf = (hip_episodes.groupBy("category")
                       .agg(F.count("*").alias("episode_rows"),
                            F.countDistinct("person_id").alias("persons"))
                       .orderBy("category").toPandas())
        summary_path = OUTPUT_DIR / "step3_HIP_summary_by_category.csv"
        summary_pdf.to_csv(summary_path, index=False, encoding="utf-8-sig")
        total_eps = int(summary_pdf["episode_rows"].sum()) if len(summary_pdf) else 0
        print("\n===== STEP 3 RESULTS =====")
        print("HIP episode rows:", total_eps)
        print("Categories:", summary_pdf.to_dict(orient="records"))
        print("Saved:", summary_path)

        if not args.no_export_episodes:
            # Windows Spark CSV writes may require Hadoop winutils.exe. For this
            # small, already-counted result, collect to pandas and write using
            # Python's local filesystem instead (no Hadoop write path).
            # Guard against unexpectedly large datasets to avoid driver OOM.
            max_local_export_rows = 100_000
            if total_eps > max_local_export_rows:
                raise RuntimeError(
                    f"Refusing pandas export of {total_eps:,} episode rows "
                    f"(limit {max_local_export_rows:,}). Use --no-export-episodes "
                    "or set up a secure distributed output environment."
                )
            episode_csv = OUTPUT_DIR / "step3_HIP_episodes.csv"
            episode_pdf = hip_episodes.toPandas()
            if len(episode_pdf) != total_eps:
                raise RuntimeError(
                    f"Export row-count mismatch: summary={total_eps}, "
                    f"episodes={len(episode_pdf)}. Check for concurrent input changes."
                )
            episode_pdf.to_csv(episode_csv, index=False, encoding="utf-8-sig")
            print("Saved patient-level episodes as a single CSV:", episode_csv)
        else:
            print("Patient-level HIP episodes NOT exported (--no-export-episodes).")

        metadata = {
            "upstream_script": UPSTREAM_PATH.name,
            "executed_utc": datetime.now(timezone.utc).isoformat(),
            "clinical_schema": CLINICAL_SCHEMA,
            "vocabulary_schema": VOCAB_SCHEMA,
            "original_visit_date_filter": "2018-01-01 < visit_date <= 2022-04-07",
            "original_birth_year_filter": "1965 <= year_of_birth <= 2005",
            "data_partner_id_proxy_used_for": proxy_used,
            "proxy_value": "mhf_SINGLE_SITE_PROXY" if proxy_used else None,
            "hip_excel_input": "HIP_concepts.xlsx (independent of Step 2 result)",
            "hip_episode_rows": total_eps,
            "patient_level_episodes_exported": not args.no_export_episodes,
            "database_writes": False,
            "execution_optimization": "localCheckpoint after major steps to truncate Spark logical plans",
            "spark_driver_memory": args.driver_memory,
            "spark_shuffle_partitions": 8,
            "spark4_integer_day_offset_adapter":
                "Cast HIP gest_value, gestation week extrema, and term durations to INT",
        }
        metadata_path = OUTPUT_DIR / "step3_run_metadata.json"
        metadata_path.write_text(json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8")
        print("Saved:", metadata_path)
        print("PostgreSQL access was read-only; no database tables were modified.")
        print("Treat episode CSVs as patient-level data; follow your local dataset policy.")
    finally:
        if options is not None:
            options.pop("password", None)
        spark.stop()
        print("Spark stopped; JDBC sessions released.")


if __name__ == "__main__":
    main()
