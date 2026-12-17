"""HIPPS Step 5 runner: call original PPS functions on OMOP synthetic data.

From replication directory:
    python run_step5.py --check-only
    python run_step5.py

If mhf.visit_occurrence really does not exist, a documented four-domain
sensitivity run is possible (NOT a full five-domain reproduction):
    python run_step5.py --allow-missing-visit

Inputs: upstream Step 5 .py and original PPS_concepts.xlsx (74 curated IDs).
Does not reuse Step 4 curation output: it was a candidate list, not curated PPS.
Outputs: PPS episode summary, concept-level PPS evidence, run metadata.
Database queries: read-only SELECT; never changes database tables or sources.
Patient-level CSVs contain identifiers and should be kept in an approved location.
"""

import argparse
import types
import json
import os
import sys
from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path

# Set before importing PySpark; necessary for Windows + Anaconda.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DateType,
)

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent / "outputs"
UPSTREAM = ROOT / "5_Define_pregnancy_episodes_with_PPS_algorithm.py"
REFERENCE_XLSX = ROOT / "PPS_concepts.xlsx"
HOST = os.environ.get("HIPPS_DB_HOST", "ohdsicdmdb.postgres.database.azure.com")
PORT = int(os.environ.get("HIPPS_DB_PORT", "5432"))
DATABASE = os.environ.get("HIPPS_DB_NAME", "tufts")
USER = os.environ.get("HIPPS_DB_USER", "dbadmin")
JAR = Path(os.environ.get(
    "PG_JDBC_JAR",
    r"C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar",
).strip('"'))
CLINICAL_SCHEMA = "mhf"
VOCAB_SCHEMA = "dbo"

# Names and data columns expected by original input_GT_concepts().
DOMAINS = {
    "condition_occurrence": ("condition_concept_id", "condition_start_date", "condition_concept_name"),
    "procedure_occurrence": ("procedure_concept_id", "procedure_date", "procedure_concept_name"),
    "observation": ("observation_concept_id", "observation_date", "observation_concept_name"),
    "measurement": ("measurement_concept_id", "measurement_date", "measurement_concept_name"),
    "visit_occurrence": ("visit_concept_id", "visit_start_date", "visit_concept_name"),
}


def read_reference():
    pdf = pd.read_excel(REFERENCE_XLSX)
    required = ["domain_concept_id", "domain_concept_name", "min_month", "max_month"]
    missing = set(required) - set(pdf.columns)
    if missing:
        raise ValueError(f"PPS_concepts.xlsx missing columns: {sorted(missing)}")
    for c in ["domain_concept_id", "min_month", "max_month"]:
        pdf[c] = pd.to_numeric(pdf[c], errors="raise")
    if pdf[required].isna().any().any():
        raise ValueError("PPS_concepts.xlsx contains null values in required fields")
    if not (pdf["domain_concept_id"] % 1 == 0).all():
        raise ValueError("PPS concept IDs must be integers")
    pdf["domain_concept_id"] = pdf["domain_concept_id"].astype("int64")
    if pdf["domain_concept_id"].duplicated().any():
        raise ValueError("PPS concept IDs are duplicated; original lookup expects unique IDs")
    if (pdf["min_month"] > pdf["max_month"]).any():
        raise ValueError("One or more PPS concepts have min_month > max_month")
    print(f"Original PPS_concepts.xlsx: {len(pdf)} rows, "
          f"{pdf.domain_concept_id.nunique()} unique concept IDs")
    print("Input mode: ORIGINAL CURATED PPS CONCEPTS (not Step 4 output)")
    return pdf[required].copy()


def load_upstream():
    # PySpark 4 / pandas 3 can convert collect_list(struct(...)) elements
    # into dicts upon toPandas(), while the original code expects a positional
    # Spark Row/list. Restore field access by name when a dict is returned.
    # This compatibility patch executes IN MEMORY; the original file is untouched.
    source = UPSTREAM.read_text(encoding="utf-8-sig")
    expected_date = "            rowdate = listitem[0]"
    expected_concept = "            rowconcept = listitem[1]"
    if source.count(expected_date) != 1 or source.count(expected_concept) != 1:
        raise RuntimeError("Unexpected original Step 5 source; refusing unsafe compatibility patch")
    source = source.replace(
        expected_date,
        '            rowdate = listitem["domain_concept_start_date"] if isinstance(listitem, dict) else listitem[0]',
        1,
    ).replace(
        expected_concept,
        '            rowconcept = listitem["domain_concept_id"] if isinstance(listitem, dict) else listitem[1]',
        1,
    )
    module = types.ModuleType("hipps_original_step5")
    module.__file__ = str(UPSTREAM)
    exec(compile(source, str(UPSTREAM), "exec"), module.__dict__)
    print("PPS source compatibility: dict/Row struct field access patched in memory; source file untouched")
    return module


def spark_from_pandas(spark, pdf):
    # Explicit types preserve original min_month/max_month numeric values.
    from pyspark.sql.types import DoubleType
    schema = StructType([
        StructField("domain_concept_id", LongType(), False),
        StructField("domain_concept_name", StringType(), False),
        StructField("min_month", DoubleType(), False),
        StructField("max_month", DoubleType(), False),
    ])
    data = [(int(r.domain_concept_id), str(r.domain_concept_name),
             float(r.min_month), float(r.max_month))
            for r in pdf.itertuples(index=False)]
    return spark.createDataFrame(data, schema)


def main():
    parser = argparse.ArgumentParser(description="Run HIPPS original Step 5 (PPS)")
    parser.add_argument("--check-only", action="store_true",
                        help="Check inputs/database schema without patient-level processing")
    parser.add_argument("--allow-missing-visit", action="store_true",
                        help="Opt into a FOUR-domain sensitivity run if mhf.visit_occurrence is absent")
    parser.add_argument("--driver-memory", default="8g")
    parser.add_argument("--max-input-rows", type=int, default=200000,
                        help="Abort before source toPandas() if matching records exceed this limit")
    args = parser.parse_args()

    for path in [UPSTREAM, REFERENCE_XLSX, JAR]:
        if not path.is_file():
            raise FileNotFoundError(f"Missing required file: {path}")
    reference = read_reference()
    upstream = load_upstream()

    print("Original Step 5 source:", UPSTREAM)
    print("Database:", HOST, DATABASE, "| clinical:", CLINICAL_SCHEMA,
          "| vocabulary:", VOCAB_SCHEMA)
    print("JDBC JAR:", JAR)
    spark = (SparkSession.builder.master("local[2]")
             .appName("HIPPS_Step5_PPS")
             .config("spark.driver.extraClassPath", str(JAR.resolve()))
             .config("spark.executor.extraClassPath", str(JAR.resolve()))
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    # Original get_PPS_episodes() refers to global spark without taking a parameter.
    upstream.spark = spark
    opts = None
    try:
        pwd = getpass("PostgreSQL password for Spark JDBC: ")
        opts = {
            "url": f"jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require",
            "user": USER, "password": pwd,
            "driver": "org.postgresql.Driver", "fetchsize": "1000",
            "sessionInitStatement": "SET default_transaction_read_only = on",
        }
        del pwd

        def read_sql(sql):
            return (spark.read.format("jdbc")
                    .options(**opts)
                    .option("dbtable", f"({sql.strip().rstrip(';')}) AS hipps_step5_src")
                    .load())

        metadata = read_sql("""
            SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema='mhf' AND table_name IN
            ('person','condition_occurrence','procedure_occurrence',
             'observation','measurement','visit_occurrence')
        """).collect()
        available = {}
        for row in metadata:
            available.setdefault(row.table_name, set()).add(row.column_name)

        required_person = {"person_id", "gender_concept_id", "year_of_birth"}
        missing = required_person - available.get("person", set())
        if missing:
            raise ValueError(f"mhf.person lacks {sorted(missing)}")
        print("Schema OK: mhf.person")

        visit_missing = False
        for table, (concept_col, date_col, _) in DOMAINS.items():
            missing = {"person_id", concept_col, date_col} - available.get(table, set())
            if missing and table == "visit_occurrence" and not available.get(table):
                visit_missing = True
                print("WARNING: mhf.visit_occurrence not found")
                continue
            if missing:
                raise ValueError(f"mhf.{table} missing required fields: {sorted(missing)}")
            print("Schema OK: mhf." + table)

        # Ensure vocabulary contains the reference name lookup source.
        read_sql("SELECT concept_id, concept_name FROM dbo.concept WHERE 1=0")
        print("Schema OK: dbo.concept")
        if args.check_only:
            if visit_missing:
                print("CHECK COMPLETE: visit_occurrence is absent. Full five-domain PPS "
                      "cannot be reproduced without it.")
                print("For a clearly labelled four-domain sensitivity run, use: "
                      "python run_step5.py --allow-missing-visit")
            else:
                print("CHECK COMPLETE: all required inputs appear available")
            print("No patient records processed or CSVs exported.")
            return

        if visit_missing and not args.allow_missing_visit:
            raise RuntimeError(
                "mhf.visit_occurrence not found. Original Step 5 uses this table. "
                "For an explicitly documented FOUR-domain sensitivity run, use "
                "python run_step5.py --allow-missing-visit (not a full reproduction)."
            )

        concepts = spark_from_pandas(spark, reference).localCheckpoint(eager=True)
        values = ",".join(str(int(v)) for v in reference["domain_concept_id"])
        # Filter by 74 known integer IDs in PostgreSQL to reduce local Spark data transfer.
        # The original function still performs its own inner joins afterward.
        def load_domain(table):
            concept_col, date_col, name_col = DOMAINS[table]
            if table == "visit_occurrence" and visit_missing:
                # Explicitly requested non-equivalent 4-domain sensitivity mode.
                schema = StructType([
                    StructField("person_id", LongType(), True),
                    StructField(concept_col, LongType(), True),
                    StructField(name_col, StringType(), True),
                    StructField(date_col, DateType(), True),
                ])
                return spark.createDataFrame([], schema)
            return read_sql(f"""
                SELECT t.person_id, t.{concept_col},
                       c.concept_name AS {name_col}, t.{date_col}
                FROM mhf.{table} t
                LEFT JOIN dbo.concept c ON c.concept_id=t.{concept_col}
                WHERE t.{concept_col} IN ({values})
                  AND t.{date_col} > DATE '2018-01-01'
                  AND t.{date_col} <= DATE '2022-04-07'
            """)

        condition = load_domain("condition_occurrence")
        procedure = load_domain("procedure_occurrence")
        observation = load_domain("observation")
        measurement = load_domain("measurement")
        visit = load_domain("visit_occurrence")
        person = read_sql("""
            SELECT p.person_id, UPPER(c.concept_name) AS gender_concept_name,
                   p.year_of_birth
            FROM mhf.person p
            LEFT JOIN dbo.concept c ON c.concept_id=p.gender_concept_id
        """)

        print("\n===== ORIGINAL STEP 5: PPS =====", flush=True)
        # Source input_GT_concepts joins on domain_concept_id and then selects
        # domain_concept_name. Supplying the full reference creates TWO columns
        # with that name (one from the clinical domain, one from PPS reference),
        # which Spark 4 rejects as ambiguous. This lookup needs only concept IDs.
        # Preserve the FULL reference for get_PPS_episodes() below, which needs
        # concept names and the curated gestational month ranges.
        concept_ids_for_join = concepts.select("domain_concept_id")
        matched = upstream.input_GT_concepts(
            condition, procedure, observation, measurement, visit,
            concept_ids_for_join
        ).localCheckpoint(eager=True)
        matched_count = matched.count()
        matched_people = matched.select("person_id").distinct().count()
        print("Matched PPS concept-event rows:", matched_count)
        print("People with matching PPS concepts:", matched_people)
        if matched_count == 0:
            raise RuntimeError(
                "No PPS matching concept events in 2018-01-01 < date <= 2022-04-07. "
                "Original PPS algorithm cannot generate episodes from an empty input."
            )
        if matched_count > args.max_input_rows:
            raise RuntimeError(
                f"PPS matching rows {matched_count:,} exceed configured safety limit "
                f"{args.max_input_rows:,}; original Step 5 brings this data into Pandas."
            )

        # Calls original Python/PySpark algorithm; no wholesale SQL rewrite.
        concept_evidence = upstream.get_PPS_episodes(concepts, matched, person)
        concept_evidence = concept_evidence.localCheckpoint(eager=True)
        print("PPS concept evidence rows:", concept_evidence.count())
        pps_episodes = upstream.get_episode_max_min_dates(concept_evidence)
        pps_episodes = pps_episodes.localCheckpoint(eager=True)
        n_episodes = pps_episodes.count()
        print("Final PPS episode rows:", n_episodes)

        # Use pandas for Windows local CSV writing: Spark .write.csv can require winutils.exe.
        # Both exports are patient-level: preserve personID and episode numbering for Step 6.
        OUT.mkdir(parents=True, exist_ok=True)
        episodes_path = OUT / "step5_PPS_episodes.csv"
        evidence_path = OUT / "step5_PPS_episode_concepts.csv"
        meta_path = OUT / "step5_run_metadata.json"
        pps_episodes.toPandas().to_csv(episodes_path, index=False, encoding="utf-8-sig")
        concept_evidence.toPandas().to_csv(evidence_path, index=False, encoding="utf-8-sig")
        report = {
            "executed_utc": datetime.now(timezone.utc).isoformat(),
            "original_step5_script": UPSTREAM.name,
            "concept_input": REFERENCE_XLSX.name,
            "concept_input_source": "ORIGINAL CURATED PPS LIST, not Step 4 curation candidates",
            "reference_concept_ids": len(reference),
            "visit_occurrence_available": not visit_missing,
            "four_domain_sensitivity_mode": bool(visit_missing),
            "original_date_window": "(2018-01-01, 2022-04-07]",
            "matched_concept_event_rows": matched_count,
            "matched_people": matched_people,
            "PPS_concept_evidence_rows": concept_evidence.count(),
            "PPS_episode_rows": n_episodes,
            "source_files_modified": False,
            "source_compatibility_patch": "In-memory dict/Row field access for collect_list(struct) after toPandas (PySpark 4 / pandas 3)",
            "database_read_only": True,
            "patient_level_exports": [episodes_path.name, evidence_path.name],
            "note": "PPS event conceptMonth is array data represented as a CSV string; "
                    "reconstruct arrays when loading for Step 6.",
        }
        meta_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print("\n===== STEP 5 RESULTS =====")
        print("PPS episode rows:", n_episodes)
        print("Saved:", episodes_path)
        print("Saved:", evidence_path)
        print("Saved:", meta_path)
        print("No database writes; source files untouched.")
        print("These two CSVs contain patient-level records; keep them in an approved folder.")
    finally:
        if opts is not None:
            opts.pop("password", None)
        spark.stop()
        print("Spark stopped; JDBC sessions released.")


if __name__ == "__main__":
    main()
