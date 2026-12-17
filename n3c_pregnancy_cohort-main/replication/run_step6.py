"""Run original HIPPS Step 6 functions with saved Step 3 + Step 5 outputs.

Windows/Anaconda/PostgreSQL OMOP synthetic data:
    cd replication
    python run_step6.py --check-only
    python run_step6.py

Original 6_Merge_pregnancy_episodes.py is NEVER modified. A small set of
source-runtime patches is applied in memory for Spark 4 / Pandas 3.
The database is read-only; local CSV exports contain person-level records.
"""
import argparse
import json
import math
import os
import re
import sys
import time
import types
from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, LongType, IntegerType,
                               StringType, DoubleType, DateType, ArrayType)

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent / 'outputs'
SOURCE = ROOT / '6_Merge_pregnancy_episodes.py'
HIP_XLSX = ROOT / 'HIP_concepts.xlsx'
HIP_CSV = OUT / 'step3_HIP_episodes.csv'
PPS_CSV = OUT / 'step5_PPS_episodes.csv'
EVIDENCE_CSV = OUT / 'step5_PPS_episode_concepts.csv'
JAR = Path(os.environ.get('PG_JDBC_JAR',
    r'C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar').strip('"'))
HOST = os.environ.get('HIPPS_DB_HOST', 'ohdsicdmdb.postgres.database.azure.com')
PORT = int(os.environ.get('HIPPS_DB_PORT', '5432'))
DATABASE = os.environ.get('HIPPS_DB_NAME', 'tufts')
USER = os.environ.get('HIPPS_DB_USER', 'dbadmin')


def patch_original_in_memory():
    """Preserve original functions; fix only incompatible invocation expressions."""
    source = SOURCE.read_text(encoding='utf-8-sig')
    patches = [
        # Spark 4 requires INT months. Cast of continuous offset truncates toward zero.
        ('F.expr("add_months(conceptDate, (11 - conceptMonth[0]))")',
         'F.expr("add_months(conceptDate, CAST((11 - conceptMonth[0]) AS INT))")'),
        # Pandas 3 Series.apply() no longer accepts positional convert_dtype parameter.
        ('return v.apply(lambda arr: [x for x in arr if deliv_cat[0] in x], "array<string>")',
         'return v.apply(lambda arr: [x for x in arr if deliv_cat.iloc[0] in x])'),
        # Concept IDs are numeric. Lower-casing numeric IDs is not an appropriate test.
        ("F.lower(F.col('condition_concept_id')).isin(concept_list)",
         "F.col('condition_concept_id').isin(concept_list)"),
        # Spark 4 ANSI semantics: array[0] fails for a missing outcome (empty array).
        # `get(array, 0)` returns NULL instead, matching the intended optional outcome.
        ("F.col('LB_delivery_date')[0]", "F.get(F.col('LB_delivery_date'), 0)"),
        ("F.col('SB_delivery_date')[0]", "F.get(F.col('SB_delivery_date'), 0)"),
        ("F.col('ECT_delivery_date')[0]", "F.get(F.col('ECT_delivery_date'), 0)"),
        ("F.col('SA_delivery_date')[0]", "F.get(F.col('SA_delivery_date'), 0)"),
        ("F.col('AB_delivery_date')[0]", "F.get(F.col('AB_delivery_date'), 0)"),
        ("F.col('DELIV_delivery_date')[0]", "F.get(F.col('DELIV_delivery_date'), 0)"),
    ]
    for old, new in patches:
        if source.count(old) != 1:
            raise RuntimeError('Original Step 6 source differs from expected; patch not safe: ' + old)
        source = source.replace(old, new, 1)
    module = types.ModuleType('hipps_original_step6')
    module.__file__ = str(SOURCE)
    exec(compile(source, str(SOURCE), 'exec'), module.__dict__)
    print('Original Step 6 functions loaded (9 small compatibility patches IN MEMORY).')
    return module


def input_checks():
    for p in [SOURCE, HIP_XLSX, HIP_CSV, PPS_CSV, EVIDENCE_CSV, JAR]:
        if not p.is_file():
            raise FileNotFoundError(f'Missing required input: {p}')
    xlsx = pd.read_excel(HIP_XLSX)
    for col in ('concept_id', 'concept_name', 'category'):
        if col not in xlsx.columns:
            raise ValueError(f'{HIP_XLSX.name} lacks {col}')
    xlsx = xlsx[['concept_id','concept_name','category']].copy()
    xlsx['concept_id'] = pd.to_numeric(xlsx['concept_id'], errors='raise').astype('int64')
    for p, expected in [(HIP_CSV, ['person_id','episode','estimated_start_date','visit_date','gest_date','category']),
                        (PPS_CSV, ['personID','person_episode_number','episode_min_date','episode_max_date','episode_max_date_plus_two_months']),
                        (EVIDENCE_CSV, ['personID','person_episode_number','conceptDate','conceptMonth'])]:
        colnames = pd.read_csv(p, nrows=0, encoding='utf-8-sig').columns.tolist()
        missing = sorted(set(expected) - set(colnames))
        if missing:
            raise ValueError(f'{p.name} lacks required fields: {missing}')
        print(f'Input OK: {p.name}; {len(colnames)} columns')
    print(f'Original HIP concept rows: {len(xlsx)}')
    return xlsx


def load_hip(spark):
    pdf = pd.read_csv(HIP_CSV, encoding='utf-8-sig', low_memory=False)
    dates = ['visit_date','estimated_start_date','gest_date']
    for c in dates:
        pdf[c] = pd.to_datetime(pdf[c], errors='coerce').dt.date
    pdf['person_id'] = pd.to_numeric(pdf['person_id'], errors='raise').astype('int64')
    pdf['episode'] = pd.to_numeric(pdf['episode'], errors='raise').astype('int64')
    # Restrict to upstream Step 6 inputs to avoid ambiguous duplicated columns.
    cols = ['person_id','episode','estimated_start_date','visit_date','gest_date','category']
    pdf = pdf[cols].astype(object).where(pd.notna(pdf), None)
    schema = StructType([StructField('person_id', LongType()),
                         StructField('episode', LongType()),
                         StructField('estimated_start_date', DateType()),
                         StructField('visit_date', DateType()),
                         StructField('gest_date', DateType()),
                         StructField('category', StringType())])
    return spark.createDataFrame(list(pdf.itertuples(index=False, name=None)), schema)


def load_pps(spark):
    pdf = pd.read_csv(PPS_CSV, encoding='utf-8-sig', low_memory=False)
    cols = ['personID','person_episode_number','episode_min_date','episode_max_date','episode_max_date_plus_two_months']
    for c in cols[:2]:
        pdf[c] = pd.to_numeric(pdf[c], errors='raise').astype('int64')
    for c in cols[2:]:
        pdf[c] = pd.to_datetime(pdf[c], errors='coerce').dt.date
    pdf = pdf[cols].astype(object).where(pd.notna(pdf), None)
    schema = StructType([StructField('personID', LongType()),
                         StructField('person_episode_number', LongType()),
                         StructField('episode_min_date', DateType()),
                         StructField('episode_max_date', DateType()),
                         StructField('episode_max_date_plus_two_months', DateType())])
    return spark.createDataFrame(list(pdf.itertuples(index=False, name=None)), schema)


def load_evidence(spark):
    pdf = pd.read_csv(EVIDENCE_CSV, encoding='utf-8-sig', low_memory=False)
    cols = ['personID','person_episode_number','conceptDate','conceptMonth']
    for c in cols[:2]:
        pdf[c] = pd.to_numeric(pdf[c], errors='raise').astype('int64')
    pdf['conceptDate'] = pd.to_datetime(pdf['conceptDate'], errors='coerce').dt.date
    def parse_months(v):
        # Step 5 may export NumPy arrays as '[4. 7.]' (space-separated),
        # while Python lists export as '[4.0, 7.0]' (comma-separated).
        # Accept both serializations without changing the month values.
        if pd.isna(v):
            raise ValueError('Null conceptMonth in Step 5 concept evidence')
        raw = str(v).strip()
        if not (raw.startswith('[') and raw.endswith(']')):
            raise ValueError(f'Invalid conceptMonth array: {v!r}')
        interior = raw[1:-1].strip()
        fields = [x for x in re.split(r'[\s,]+', interior) if x]
        if len(fields) != 2:
            raise ValueError(f'Expected 2-element conceptMonth array, found {v!r}')
        try:
            values = [float(field) for field in fields]
        except ValueError as exc:
            raise ValueError(f'Non-numeric conceptMonth array: {v!r}') from exc
        if not all(math.isfinite(x) for x in values):
            raise ValueError(f'Non-finite conceptMonth array: {v!r}')
        return values
    pdf['conceptMonth'] = pdf['conceptMonth'].map(parse_months)
    pdf = pdf[cols].astype(object).where(pd.notna(pdf), None)
    schema = StructType([StructField('personID', LongType()),
                         StructField('person_episode_number', LongType()),
                         StructField('conceptDate', DateType()),
                         StructField('conceptMonth', ArrayType(DoubleType()))])
    return spark.createDataFrame(list(pdf.itertuples(index=False, name=None)), schema)


def checkpoint(df, label):
    start = time.perf_counter()
    print(f'[PLAN BOUNDARY] Materializing {label}...', flush=True)
    df = df.localCheckpoint(eager=True)
    print(f'[PLAN BOUNDARY] {label} ready in {time.perf_counter()-start:.1f}s; rows={df.count()}', flush=True)
    return df


def main():
    parser = argparse.ArgumentParser(description='HIPPS original Step 6: merge HIP/PPS')
    parser.add_argument('--check-only', action='store_true', help='Validate files and database schema only')
    parser.add_argument('--driver-memory', default='8g')
    parser.add_argument('--max-export-rows', type=int, default=200000)
    args = parser.parse_args()
    reference = input_checks()
    upstream = patch_original_in_memory()
    print('Step 3 HIP CSV:', HIP_CSV)
    print('Step 5 PPS CSV:', PPS_CSV)
    print('Step 5 PPS concept evidence:', EVIDENCE_CSV)
    print('Source:', SOURCE)
    print('Database:', HOST, DATABASE, '| mhf clinical / dbo vocabulary')

    spark = (SparkSession.builder.master('local[2]')
             .appName('HIPPS_Step6_merge')
             .config('spark.driver.extraClassPath', str(JAR.resolve()))
             .config('spark.executor.extraClassPath', str(JAR.resolve()))
             .config('spark.driver.memory', args.driver_memory)
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    opts = None
    try:
        pwd = getpass('PostgreSQL password for Spark JDBC: ')
        opts = dict(url=f'jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require',
                    user=USER,password=pwd,driver='org.postgresql.Driver',
                    fetchsize='1000',
                    sessionInitStatement='SET default_transaction_read_only = on')
        del pwd
        def read_sql(sql):
            return (spark.read.format('jdbc').options(**opts)
                    .option('dbtable',f'({sql.strip().rstrip(";")}) AS hipps_step6_source').load())
        rows = read_sql("""SELECT table_name,column_name FROM information_schema.columns
                           WHERE table_schema='mhf' AND table_name IN
                           ('person','condition_occurrence','procedure_occurrence','measurement','observation')""").collect()
        fields = {}
        for row in rows:
            fields.setdefault(row.table_name,set()).add(row.column_name)
        domains = {
            'condition_occurrence': ('condition_concept_id','condition_start_date','condition_concept_name'),
            'procedure_occurrence': ('procedure_concept_id','procedure_date','procedure_concept_name'),
            'measurement': ('measurement_concept_id','measurement_date','measurement_concept_name'),
            'observation': ('observation_concept_id','observation_date','observation_concept_name'),
        }
        for table,(cid,dtcol,name) in domains.items():
            missing = {'person_id',cid,dtcol} - fields.get(table,set())
            if missing:
                raise ValueError(f'mhf.{table} missing fields: {sorted(missing)}')
            print('Schema OK: mhf.'+table)
        if 'person_id' not in fields.get('person',set()):
            raise ValueError('mhf.person missing person_id')
        print('Schema OK: mhf.person')
        read_sql('SELECT concept_id,concept_name FROM dbo.concept WHERE 1=0')
        print('Schema OK: dbo.concept')
        if args.check_only:
            print('CHECK COMPLETE. No algorithm computation or CSV output.')
            return

        hip = checkpoint(load_hip(spark),'Step 3 HIP events')
        pps = checkpoint(load_pps(spark),'Step 5 PPS events')
        evidence = checkpoint(load_evidence(spark),'Step 5 PPS concept evidence')
        if hip.count() == 0 or pps.count() == 0 or evidence.count() == 0:
            raise ValueError('Step 3 or Step 5 input has zero rows; cannot merge')

        x = reference[['concept_id','concept_name','category']].copy()
        x['concept_name'] = x['concept_name'].fillna('').astype(str)
        x['category'] = x['category'].fillna('').astype(str)
        ref_schema = StructType([StructField('concept_id',LongType()),
                                 StructField('concept_name',StringType()),
                                 StructField('category',StringType())])
        hip_concepts = spark.createDataFrame(
            [(int(r.concept_id),str(r.concept_name),str(r.category)) for r in x.itertuples(index=False)],
            ref_schema)
        outcomes = checkpoint(upstream.filter_to_any_outcome(hip_concepts), 'outcome reference concepts')
        ids = [int(r.concept_id) for r in outcomes.select('concept_id').distinct().collect()]
        if not ids:
            raise RuntimeError('No outcome concept IDs in HIP_concepts.xlsx')
        allowed = ','.join(map(str,ids))

        def domain(table):
            cid,dtcol,name = domains[table]
            value = ('t.value_as_string' if table=='observation' else
                     't.value_as_number' if table=='measurement' else
                     f'c.concept_name')
            alias = ('value_as_string' if table=='observation' else
                     'value_as_number' if table=='measurement' else None)
            selects = f't.person_id, t.{cid}, t.{dtcol}, c.concept_name AS {name}'
            if alias:
                # Standard OMOP has value_as_string and value_as_number, but some synthetic schemas may omit.
                if alias in fields[table]:
                    selects += f', CAST(t.{alias} AS text) AS {alias}'
                else:
                    selects += f', NULL::{"double precision" if alias=="value_as_number" else "text"} AS {alias}'
            return read_sql(f'''SELECT {selects} FROM mhf.{table} t
                LEFT JOIN dbo.concept c ON c.concept_id=t.{cid}
                WHERE t.{cid} IN ({allowed})''')

        condition = domain('condition_occurrence')
        procedure = domain('procedure_occurrence')
        measurement = domain('measurement')
        observation = domain('observation')

        person_cols = fields['person']
        missing_person_keys = {'race_concept_id', 'ethnicity_concept_id'} - person_cols
        if missing_person_keys:
            raise ValueError('mhf.person missing required demographic concept IDs: ' + str(sorted(missing_person_keys)))
        def pfield(col,typ):
            return f'p.{col}' if col in person_cols else f'NULL::{typ} AS {col}'
        person = read_sql(f'''SELECT p.person_id,
                    {pfield('year_of_birth','integer')},
                    {pfield('month_of_birth','integer')},
                    {pfield('location_id','bigint')},
                    'mhf_SINGLE_SITE_PROXY'::text AS data_partner_id,
                    rc.concept_name AS race_concept_name,
                    ec.concept_name AS ethnicity_concept_name
                FROM mhf.person p
                LEFT JOIN dbo.concept rc ON rc.concept_id = p.race_concept_id
                LEFT JOIN dbo.concept ec ON ec.concept_id = p.ethnicity_concept_id''')

        print('\n===== ORIGINAL STEP 6: HIP + PPS MERGE =====',flush=True)
        associated = checkpoint(upstream.outcomes_per_episode(
            procedure,condition,measurement,observation,pps,outcomes,evidence),
            'PPS outcome candidates')
        pps_outcomes = checkpoint(upstream.add_outcomes(associated,pps),
                                  'PPS episodes with outcomes')
        merged = checkpoint(upstream.final_merged_episodes(hip,pps_outcomes),
                             'HIP + PPS merged candidates')
        de_duped = checkpoint(upstream.final_merged_episodes_no_duplicates(merged),
                              'HIP + PPS deduplicated episodes')
        final = checkpoint(upstream.final_merged_episode_detailed(de_duped, person),
                           'final merged episodes with demographics')
        final_count=final.count()
        if final_count > args.max_export_rows:
            raise ValueError(f'Final rows {final_count} exceed --max-export-rows {args.max_export_rows}')
        summary=(final.groupBy('HIP_flag','PPS_flag','HIP_outcome_category','PPS_outcome_category')
                 .agg(F.count('*').alias('episode_rows')))
        OUT.mkdir(parents=True,exist_ok=True)
        main_path=OUT/'step6_merged_episodes.csv'
        summary_path=OUT/'step6_merge_summary.csv'
        metadata_path=OUT/'step6_run_metadata.json'
        final.toPandas().to_csv(main_path,index=False,encoding='utf-8-sig')
        summary.toPandas().to_csv(summary_path,index=False,encoding='utf-8-sig')
        flags=(final.groupBy('HIP_flag','PPS_flag').count().orderBy('HIP_flag','PPS_flag').collect())
        report={
            'executed_utc':datetime.now(timezone.utc).isoformat(),
            'original_step6_script':SOURCE.name,
            'inputs':[str(HIP_CSV.name),str(PPS_CSV.name),str(EVIDENCE_CSV.name),HIP_XLSX.name],
            'original_functions':['filter_to_any_outcome','outcomes_per_episode','add_outcomes',
                'final_merged_episodes','final_merged_episodes_no_duplicates','final_merged_episode_detailed'],
            'HIP_rows_input':hip.count(), 'PPS_rows_input':pps.count(),
            'PPS_evidence_rows_input':evidence.count(),
            'merged_episode_rows':final_count,
            'flags':[{'HIP_flag':r.HIP_flag,'PPS_flag':r.PPS_flag,'count':r['count']} for r in flags],
            'compatibility_patches':['Spark4 add_months INT cast (truncation toward zero)',
               'Pandas3 Series.apply signature', 'numeric condition_concept_id match',
               'Spark4 safe get(array, 0) for six optional outcome categories'],
            'proxy_data_partner_id':'mhf_SINGLE_SITE_PROXY (NOT real site ID)',
            'database_read_only':True,'original_files_modified':False,
            'patient_level_export':main_path.name,
        }
        metadata_path.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
        print('\n===== STEP 6 RESULTS =====',flush=True)
        print('Final merged episode rows:',final_count)
        print('HIP/PPS flag counts:',report['flags'])
        print('Saved:',main_path)
        print('Saved:',summary_path)
        print('Saved:',metadata_path)
        print('No PostgreSQL writes; source files unchanged.')
    finally:
        if opts is not None:
            opts.pop('password',None)
        spark.stop()
        print('Spark stopped; JDBC sessions released.')

if __name__=='__main__':
    main()
