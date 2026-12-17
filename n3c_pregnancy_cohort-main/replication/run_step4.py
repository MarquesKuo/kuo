"""HIPPS Step 4 runner: gestational-timing-specific concepts for PPS.

Run from replication/:
    python run_step4.py --check-only
    python run_step4.py

Sources: original HIPPS Step 4 functions, original Highly_specific_concepts.xlsx,
         Step 3's replication/outputs/step3_HIP_episodes.csv, mhf clinical tables.

This uses original upstream functions; source-level compatibility patches exist
ONLY in memory (trailing-colon syntax error and invalid full-term-date fallback).
Drug concept matching also uses a temporary Spark-only column alias.

PostgreSQL operations are SELECT only; source files and DB values are untouched.
Exports are concept-level statistical summaries, not patient-level episodes;
small-cell reporting/disclosure policies still apply.
"""

import argparse
import ast
import importlib.util
import json
import os
import sys
from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, LongType,
                               StringType, DateType)

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent / "outputs"
UPSTREAM = ROOT / "4_Identify_gestational_timing_specific_concepts_for_PPS.py"
REFERENCE_XLSX = ROOT / "Highly_specific_concepts.xlsx"
HIP_CSV = OUT / "step3_HIP_episodes.csv"
HOST = os.environ.get("HIPPS_DB_HOST", "ohdsicdmdb.postgres.database.azure.com")
PORT = int(os.environ.get("HIPPS_DB_PORT", "5432"))
DATABASE = os.environ.get("HIPPS_DB_NAME", "tufts")
USER = os.environ.get("HIPPS_DB_USER", "dbadmin")
CLINICAL_SCHEMA = "mhf"
VOCAB_SCHEMA = "dbo"
JAR = Path(os.environ.get(
    "PG_JDBC_JAR", r"C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar"
).strip('"'))


def require_files():
    for path in (UPSTREAM, REFERENCE_XLSX, HIP_CSV, JAR):
        if not path.is_file():
            raise FileNotFoundError(f"Required file not found: {path}")


def load_reference():
    pdf = pd.read_excel(REFERENCE_XLSX)
    if "concept_id" not in pdf.columns:
        raise ValueError("Highly_specific_concepts.xlsx lacks concept_id")
    ids = pd.to_numeric(pdf["concept_id"], errors="raise")
    if ids.isna().any() or not (ids % 1 == 0).all():
        raise ValueError("Concept IDs must be non-null whole numbers")
    unique = sorted({int(x) for x in ids})
    if not unique:
        raise ValueError("The original reference concept list is empty")
    print(f"Original Highly_specific_concepts.xlsx: {len(pdf)} rows; "
          f"{len(unique)} unique concept IDs")
    print("Input mode: ORIGINAL REFERENCE LIST (not Step 2's empty output)")
    return unique


def load_hip_episodes(spark):
    needed = ["person_id", "episode", "estimated_start_date", "visit_date", "category"]
    pdf = pd.read_csv(HIP_CSV, usecols=needed, low_memory=False)
    if pdf.empty:
        raise ValueError("Step 3 HIP episodes CSV is empty")
    eligible = pdf.loc[~pdf["category"].isin(["PREG", "DELIV"])].copy()
    for field in ["estimated_start_date", "visit_date"]:
        eligible[field] = pd.to_datetime(eligible[field], errors="coerce").dt.date
    numeric = pd.to_numeric(eligible["person_id"], errors="coerce")
    if numeric.isna().any() or not (numeric % 1 == 0).all():
        raise ValueError("HIP episodes contain invalid person_id")
    if eligible[["episode", "category", "estimated_start_date", "visit_date"]].isna().any().any():
        raise ValueError("Eligible HIP episodes have missing category, episode or date fields")
    records = [
        (int(pid), str(ep), start, end, str(cat))
        for pid, ep, start, end, cat in zip(
            numeric.tolist(), eligible["episode"].tolist(),
            eligible["estimated_start_date"].tolist(), eligible["visit_date"].tolist(),
            eligible["category"].tolist()
        )
    ]
    schema = StructType([
        StructField("person_id", LongType(), False),
        StructField("episode", StringType(), False),
        StructField("estimated_start_date", DateType(), False),
        StructField("visit_date", DateType(), False),
        StructField("category", StringType(), False),
    ])
    df = spark.createDataFrame(records, schema)
    print(f"Step 3 HIP CSV: {len(pdf)} total episodes; "
          f"{len(eligible)} outcome episodes eligible for Step 4")
    return df


def load_original_with_compatibility():
    source = UPSTREAM.read_text(encoding="utf-8-sig")
    # Original main() assignment ends with an invalid ':'; only edit in memory.
    old = ("    get_unique_GT_specific_concepts_for_curation_df = "
           "get_unique_GT_specific_concepts_for_curation("
           "reformat_and_rem_highly_variable_timing_concepts_df, "
           "get_gestational_timing_info_per_concept_df):")
    new = old[:-1]
    if source.count(old) != 1:
        raise RuntimeError("Upstream Step 4 syntax line differs; inspect original source")
    source = source.replace(old, new)
    # Spark 4 compatibility: an empty string is not a valid fallback DATE.
    # This only affects non-LB rows, for which the original intended NULL FT date.
    if source.count(".otherwise('')") != 1:
        raise RuntimeError("Upstream FT-date fallback differs; inspect original source")
    source = source.replace(".otherwise('')", ".otherwise(F.lit(None).cast('date'))")
    ast.parse(source, filename=str(UPSTREAM))
    spec = importlib.util.spec_from_loader("hipps_step4_original_adapted", loader=None)
    module = importlib.util.module_from_spec(spec)
    exec(compile(source, str(UPSTREAM), "exec"), module.__dict__)
    print("Upstream functions loaded; two in-memory Spark 4/source syntax fixes applied")
    return module


def main():
    parser = argparse.ArgumentParser(description="HIPPS Step 4; use original reference concepts")
    parser.add_argument("--check-only", action="store_true",
                        help="Validate files/schema without processing patient records")
    parser.add_argument("--driver-memory", default="8g")
    args = parser.parse_args()

    require_files()
    ids = load_reference()
    header = pd.read_csv(HIP_CSV, nrows=0).columns.tolist()
    missing = set(["person_id", "episode", "estimated_start_date", "visit_date", "category"]) - set(header)
    if missing:
        raise ValueError(f"Step 3 CSV lacks required columns: {sorted(missing)}")
    upstream = load_original_with_compatibility()
    print("Original Step 4 source:", UPSTREAM)
    print("Database:", HOST, DATABASE, "| clinical:", CLINICAL_SCHEMA, "| vocabulary:", VOCAB_SCHEMA)

    spark = (SparkSession.builder.master("local[2]")
             .appName("HIPPS_Step4_PPS_Concepts")
             .config("spark.driver.extraClassPath", str(JAR.resolve()))
             .config("spark.executor.extraClassPath", str(JAR.resolve()))
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    options = None
    try:
        password = getpass("PostgreSQL password for Spark JDBC: ")
        options = {
            "url": f"jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require",
            "user": USER, "password": password,
            "driver": "org.postgresql.Driver", "fetchsize": "1000",
            "sessionInitStatement": "SET default_transaction_read_only = on",
        }
        del password

        def read_sql(sql):
            return (spark.read.format("jdbc")
                    .options(**options)
                    .option("dbtable", f"({sql.strip().rstrip(';')}) AS hipps_step4_source")
                    .load())

        metadata = read_sql("""
            SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema='mhf' AND table_name IN
             ('condition_occurrence','procedure_occurrence','measurement',
              'observation','drug_exposure')
        """).collect()
        cols = {}
        for r in metadata:
            cols.setdefault(r.table_name, set()).add(r.column_name)
        required = {
            "condition_occurrence": ["person_id", "condition_concept_id", "condition_start_date"],
            "procedure_occurrence": ["person_id", "procedure_concept_id", "procedure_date"],
            "measurement": ["person_id", "measurement_concept_id", "measurement_date"],
            "observation": ["person_id", "observation_concept_id", "observation_date"],
            "drug_exposure": ["person_id", "drug_concept_id", "drug_exposure_start_date"],
        }
        for table, fields in required.items():
            missing = set(fields) - cols.get(table, set())
            if missing:
                raise ValueError(f"mhf.{table} missing {sorted(missing)}")
            print("Schema OK: mhf." + table)
        if args.check_only:
            print("CHECK COMPLETE: no patient records processed; no CSV written")
            return

        episodes = load_hip_episodes(spark).localCheckpoint(eager=True)
        concept_ids = spark.createDataFrame([(i,) for i in ids], ["concept_id"])
        # Predicate pushdown is equivalent to upstream inner join with reference IDs;
        # it avoids importing irrelevant records from five very large domain tables.
        values = ",".join(map(str, ids))  # validated integer IDs, never user SQL text
        def clinical(table, col, date_col):
            return read_sql(f"""
                SELECT t.person_id, t.{col}, c.concept_name AS {table.split('_')[0]}_concept_name,
                       t.{date_col}
                FROM mhf.{table} t
                LEFT JOIN dbo.concept c ON c.concept_id=t.{col}
                WHERE t.{col} IN ({values})
            """)
        # Names must exactly match original Step 4 function requirements.
        condition = clinical("condition_occurrence", "condition_concept_id", "condition_start_date")
        procedure = clinical("procedure_occurrence", "procedure_concept_id", "procedure_date")
        measurement = clinical("measurement", "measurement_concept_id", "measurement_date")
        observation = clinical("observation", "observation_concept_id", "observation_date")
        drug = clinical("drug_exposure", "drug_concept_id", "drug_exposure_start_date")
        # Original Step 4 mistakenly matches preg concept IDs to drug_exposure_id.
        # Temporary alias fixes matching while keeping drug_concept_id for output.
        drug_for_original = drug.withColumn("drug_exposure_id", F.col("drug_concept_id"))

        print("\n===== ORIGINAL STEP 4: Gestational timing specificity =====", flush=True)
        domain_events = upstream.get_domain_concepts_per_episode(
            episodes, drug_for_original, observation, measurement,
            procedure, condition, concept_ids
        ).localCheckpoint(eager=True)
        print("Matched concept-event rows inside eligible HIP episodes:", domain_events.count(), flush=True)
        timing = upstream.get_gestational_timing_info_per_concept(
            domain_events
        ).localCheckpoint(eager=True)
        filtered = upstream.reformat_and_rem_highly_variable_timing_concepts(
            timing
        ).localCheckpoint(eager=True)
        final = upstream.get_unique_GT_specific_concepts_for_curation(
            filtered, timing
        ).localCheckpoint(eager=True)

        # Aggregated concept-level outputs only; no person_id or episode rows exported.
        OUT.mkdir(parents=True, exist_ok=True)
        by_outcome = OUT / "step4_timing_by_outcome.csv"
        unique = OUT / "step4_GT_specific_concepts_for_curation.csv"
        filtered.toPandas().to_csv(by_outcome, index=False, encoding="utf-8-sig")
        final.toPandas().to_csv(unique, index=False, encoding="utf-8-sig")
        count_by_outcome = filtered.count()
        count_unique = final.count()
        report = {
            "executed_utc": datetime.now(timezone.utc).isoformat(),
            "source": UPSTREAM.name,
            "reference_concepts": REFERENCE_XLSX.name,
            "step2_local_highly_specific_output_used": False,
            "step3_input": HIP_CSV.name,
            "reference_concept_ids": len(ids),
            "timing_outcome_rows": count_by_outcome,
            "curation_concept_rows": count_unique,
            "drug_concept_match_alias": True,
            "upstream_in_memory_fixes": ["main syntax colon", "non-LB empty full-term date fallback"],
            "db_read_only": True,
            "patient_event_export": False,
            "note": "Step 4 candidate concepts for curation; not automatically the curated PPS_concepts.xlsx",
        }
        meta_path = OUT / "step4_run_metadata.json"
        meta_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print("\n===== STEP 4 RESULTS =====")
        print("Timing by outcome rows:", count_by_outcome)
        print("Unique GT-specific concepts for curation:", count_unique)
        print("Saved:", by_outcome)
        print("Saved:", unique)
        print("Saved:", meta_path)
        print("No database writes; original source files untouched")
    finally:
        if options is not None:
            options.pop("password", None)
        spark.stop()
        print("Spark stopped; JDBC sessions released")


if __name__ == "__main__":
    main()
