"""HIPPS Step 7 ESD, calling original functions with read-only PostgreSQL.

Place in project/replication and run:
  python run_step7.py --check-only
  python run_step7.py

Never modifies original source scripts, workbook contents, or database tables.
"""
import argparse
import json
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
                               StringType, DateType, DoubleType)

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent / 'outputs'
SOURCE = ROOT / '7_Infer_start_date_with_ESD_algorithm_and_add_metadata.py'
MERGED_CSV = OUT / 'step6_merged_episodes.csv'
PPS_XLSX = ROOT / 'PPS_concepts.xlsx'
TERM_XLSX = ROOT / 'Matcho_term_durations.xlsx'
JAR = Path(os.environ.get('PG_JDBC_JAR',
    r'C:\Users\ROG\Desktop\Research Assistant\postgresql-42.7.15.jar').strip('"'))
HOST = os.environ.get('HIPPS_DB_HOST', 'ohdsicdmdb.postgres.database.azure.com')
PORT = int(os.environ.get('HIPPS_DB_PORT', '5432'))
DATABASE = os.environ.get('HIPPS_DB_NAME', 'tufts')
USER = os.environ.get('HIPPS_DB_USER', 'dbadmin')


def load_original():
    """Apply narrow Spark 4 compatibility fixes to source in memory only."""
    src = SOURCE.read_text(encoding='utf-8-sig')
    changes = [
        # In source, the unescaped regex | creates an empty regex branch.
        # Intended operation is removing literal source prefixes.
        ("F.regexp_replace('domain_value', '|text_result_val:', '')",
         "F.regexp_replace('domain_value', r'\\|text_result_val:', '')"),
        ("F.regexp_replace('domain_value', '|mapped_text_result_val:', '')",
         "F.regexp_replace('domain_value', r'\\|mapped_text_result_val:', '')"),
        # Spark 4 default ANSI mode raises on text values such as 'weeks' or 'NA'.
        # try_cast returns NULL, equivalent to legacy permissive cast.
        ('preg_related_concepts.domain_value.cast(IntegerType())',
         'F.expr("try_cast(domain_value AS INT)")'),
        # Strict date coercion: absent inferred date should be NULL, not ''.
        ".otherwise(''))" ,
    ]
    for entry in changes[:3]:
        old, new = entry
        if src.count(old) != 1:
            raise RuntimeError('Unexpected Step 7 source; cannot patch safely: ' + old)
        src = src.replace(old, new, 1)
    old = "F.expr(\"date_sub(domain_concept_start_date, (domain_value*7))\")).otherwise(''))"
    new = "F.expr(\"date_sub(domain_concept_start_date, (domain_value*7))\")).otherwise(F.lit(None).cast(DateType())))"
    if src.count(old) != 1:
        raise RuntimeError('Step 7 source has changed near extrapolated_preg_start')
    src = src.replace(old, new, 1)
    old = 'F.col("extrapolated_preg_start") == \'\''
    if src.count(old) != 1:
        raise RuntimeError('Step 7 source has changed near blank-date test')
    src = src.replace(old, 'F.col("extrapolated_preg_start").isNull()', 1)
    # Avoid ZeroDivisionError in diagnostic printing when no GR3m intervals exist.
    old = 'percMajority = (majorityOverlapCountTotal / intervalsCountTotal)*100'
    new = 'percMajority = (majorityOverlapCountTotal / intervalsCountTotal)*100 if intervalsCountTotal else 0.0'
    if src.count(old) != 1:
        raise RuntimeError('Step 7 source has changed near summary percentage')
    src = src.replace(old, new, 1)
    module = types.ModuleType('hipps_original_step7')
    module.__file__ = str(SOURCE)
    exec(compile(src, str(SOURCE), 'exec'), module.__dict__)
    print('Loaded original Step 7 functions (6 in-memory compatibility fixes).')
    return module


def inputs():
    for path in [SOURCE, MERGED_CSV, PPS_XLSX, TERM_XLSX, JAR]:
        if not path.is_file():
            raise FileNotFoundError(f'Missing required file: {path}')
    required = ['person_id','episode_number','recorded_episode_start','recorded_episode_end',
                'HIP_outcome_category','HIP_end_date','PPS_outcome_category','PPS_end_date',
                'year_of_birth','month_of_birth','race_concept_name','ethnicity_concept_name']
    csv_fields = pd.read_csv(MERGED_CSV, nrows=0, encoding='utf-8-sig').columns.tolist()
    missing = sorted(set(required) - set(csv_fields))
    if missing:
        raise ValueError('Step 6 CSV missing expected fields: ' + str(missing))
    concepts = pd.read_excel(PPS_XLSX)
    terms = pd.read_excel(TERM_XLSX)
    for label, frame, columns in [('PPS', concepts, ['domain_concept_id','min_month','max_month']),
                                  ('Term duration', terms, ['category','min_term','max_term','retry'])]:
        missing = sorted(set(columns)-set(frame.columns))
        if missing:
            raise ValueError(f'{label} workbook missing columns: {missing}')
    print(f'Input OK: {MERGED_CSV.name}, {len(csv_fields)} columns')
    print(f'Original PPS concepts: {len(concepts)} rows; {concepts.domain_concept_id.nunique()} unique IDs')
    print(f'Original term-duration rules: {len(terms)} rows')
    return csv_fields, concepts, terms


def spark_frame_from_merged(spark, cols):
    pdf = pd.read_csv(MERGED_CSV, encoding='utf-8-sig', low_memory=False)
    if len(pdf) == 0:
        raise ValueError('Step 6 CSV is empty')
    # The original Step 7 requires the complete Step 6 data, including dates/demographics.
    date_cols = {'recorded_episode_start','recorded_episode_end','HIP_end_date',
                 'PPS_end_date','date_of_birth','pregnancy_start'}
    int_cols = {'person_id','episode_number','year_of_birth','month_of_birth',
                'location_id','HIP_flag','PPS_flag'}
    float_cols = {'recorded_episode_length'}
    # Drop only an optional redundant already-computed date of birth; retain all other columns.
    if 'date_of_birth' in pdf.columns:
        pdf = pdf.drop(columns=['date_of_birth'])
    schema_fields = []
    for col in pdf.columns:
        if col in date_cols or col.endswith('_date') or col.endswith('_start') or col.endswith('_end'):
            pdf[col] = pd.to_datetime(pdf[col], errors='coerce').dt.date
            typ = DateType()
        elif col in int_cols:
            pdf[col] = pd.to_numeric(pdf[col], errors='coerce').astype('Int64')
            typ = LongType()
        elif col in float_cols:
            pdf[col] = pd.to_numeric(pdf[col], errors='coerce')
            typ = DoubleType()
        else:
            pdf[col] = pdf[col].astype('string')
            typ = StringType()
        schema_fields.append(StructField(col, typ, True))
    pdf = pdf.astype(object).where(pd.notna(pdf), None)
    return spark.createDataFrame(list(pdf.itertuples(index=False, name=None)), StructType(schema_fields))


def reference_frames(spark, concepts, terms):
    c = concepts[['domain_concept_id','min_month','max_month']].copy()
    c['domain_concept_id'] = pd.to_numeric(c['domain_concept_id'],errors='raise').astype('int64')
    for field in ('min_month','max_month'):
        c[field] = pd.to_numeric(c[field],errors='coerce')
    c = c.astype(object).where(pd.notna(c),None)
    cschema = StructType([StructField('domain_concept_id',LongType()),
                          StructField('min_month',DoubleType()),
                          StructField('max_month',DoubleType())])
    cdf = spark.createDataFrame(list(c.itertuples(index=False,name=None)),cschema)
    t = terms[['category','max_term','min_term','retry']].copy()
    for field in ('max_term','min_term','retry'):
        t[field] = pd.to_numeric(t[field],errors='raise').astype('int64')
        if t[field].abs().max() > 2147483647:
            raise ValueError('Term duration outside Spark INT range: '+field)
    t = t.astype(object).where(pd.notna(t),None)
    tschema = StructType([StructField('category',StringType()),
                          StructField('max_term',IntegerType()),
                          StructField('min_term',IntegerType()),
                          StructField('retry',IntegerType())])
    tdf = spark.createDataFrame([(r.category,int(r.max_term),int(r.min_term),int(r.retry))
                                  for r in t.itertuples(index=False)],tschema)
    return cdf,tdf


def checkpoint(df, label):
    start = time.perf_counter()
    print(f'[PLAN BOUNDARY] Materializing {label}...',flush=True)
    df = df.localCheckpoint(eager=True)
    print(f'[PLAN BOUNDARY] {label} ready in {time.perf_counter()-start:.1f}s; rows={df.count()}',flush=True)
    return df


def main():
    parser = argparse.ArgumentParser(description='HIPPS Step 7 ESD and metadata')
    parser.add_argument('--check-only',action='store_true')
    parser.add_argument('--driver-memory',default='8g')
    parser.add_argument('--max-export-rows',type=int,default=200000)
    args = parser.parse_args()
    fields, concepts, terms = inputs()
    original = load_original()
    print('Source:',SOURCE)
    print('Database:',HOST,DATABASE,'| mhf clinical / dbo vocabulary')
    spark = (SparkSession.builder.master('local[2]').appName('HIPPS_Step7_ESD')
             .config('spark.driver.extraClassPath',str(JAR.resolve()))
             .config('spark.executor.extraClassPath',str(JAR.resolve()))
             .config('spark.driver.memory',args.driver_memory)
             .config('spark.sql.shuffle.partitions','8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    opts = None
    try:
        password = getpass('PostgreSQL password for Spark JDBC: ')
        opts = dict(url=f'jdbc:postgresql://{HOST}:{PORT}/{DATABASE}?sslmode=require',
                    user=USER,password=password,driver='org.postgresql.Driver',
                    fetchsize='1000',sessionInitStatement='SET default_transaction_read_only = on')
        del password
        def read_sql(sql):
            return (spark.read.format('jdbc').options(**opts)
                    .option('dbtable',f'({sql.strip().rstrip(";")}) AS hipps_step7_source').load())
        fieldrows = read_sql('''SELECT table_name,column_name FROM information_schema.columns
          WHERE table_schema='mhf' AND table_name IN
          ('condition_occurrence','procedure_occurrence','measurement','observation')''').collect()
        schema = {}
        for r in fieldrows:
            schema.setdefault(r.table_name,set()).add(r.column_name)
        domains = {
          'condition_occurrence':('condition_concept_id','condition_start_date','condition_concept_name'),
          'observation':('observation_concept_id','observation_date','observation_concept_name'),
          'measurement':('measurement_concept_id','measurement_date','measurement_concept_name'),
          'procedure_occurrence':('procedure_concept_id','procedure_date','procedure_concept_name')}
        for table,(cid,dtcol,namecol) in domains.items():
            missing = {'person_id',cid,dtcol} - schema.get(table,set())
            if missing:
                raise ValueError(f'mhf.{table} missing columns: {sorted(missing)}')
            print('Schema OK: mhf.'+table)
        read_sql('SELECT concept_id,concept_name FROM dbo.concept WHERE 1=0')
        print('Schema OK: dbo.concept')
        if args.check_only:
            print('CHECK COMPLETE. No pregnancy algorithm executed; no files exported.')
            return

        merged = checkpoint(spark_frame_from_merged(spark,fields), 'Step 6 merged episodes')
        pps,term = reference_frames(spark,concepts,terms)
        pps = checkpoint(pps,'original PPS concept month ranges')
        term = checkpoint(term,'original outcome term duration rules')
        # Limit source-domain scans to concepts potentially used by original get_timing_concepts().
        # This is a pushdown optimization, not an outcome or pregnancy-date filter.
        other_ids = [3011536,3026070,3024261,4260747,40758410,3002549,43054890,
                     46234792,4266763,40485048,3048230,3002209,3012266,
                     3036844,3001105,3050433,1175623,3024973,3036322,3038318,
                     3038608,4059478,4128833,40490322,40760182,40760183,42537958,
                     3002314,3043737,4058439,4072438,4089559,44817092]
        ids = sorted(set(other_ids) | set(int(x) for x in concepts.domain_concept_id))
        allowed = ','.join(str(x) for x in ids)
        def domain(table):
            cid,datecol,namecol = domains[table]
            valuecol = ('value_as_string' if table=='observation' else
                        'value_as_number' if table=='measurement' else None)
            fields_for_table = schema[table]
            cols = f't.person_id, t.{cid}, t.{datecol}, c.concept_name AS {namecol}'
            if valuecol is not None:
                if valuecol in fields_for_table:
                    cols += f', CAST(t.{valuecol} AS text) AS {valuecol}'
                else:
                    cols += f', NULL::text AS {valuecol}'
            sql = f'''SELECT {cols} FROM mhf.{table} t
                 LEFT JOIN dbo.concept c ON c.concept_id = t.{cid}
                 WHERE (t.{cid} IN ({allowed}) OR lower(c.concept_name) LIKE '%gestation period,%')'''
            return read_sql(sql)
        condition = domain('condition_occurrence')
        observation = domain('observation')
        measurement = domain('measurement')
        procedure = domain('procedure_occurrence')
        print('\n===== ORIGINAL STEP 7: ESD =====',flush=True)
        timing_evidence = checkpoint(original.get_timing_concepts(
            condition,observation,measurement,procedure,merged,pps),
            'gestational timing evidence inside merged episodes')
        inferred = checkpoint(original.episodes_with_gestational_timing_info(timing_evidence),
                              'ESD inferred starts and precision')
        final = checkpoint(original.merged_episodes_with_metadata(inferred,merged,term),
                           'final pregnancies with ESD metadata')
        rows = final.count()
        if rows > args.max_export_rows:
            raise ValueError(f'{rows} rows exceed --max-export-rows {args.max_export_rows}')
        OUT.mkdir(parents=True,exist_ok=True)
        out_csv = OUT/'step7_final_pregnancy_episodes.csv'
        summary_csv = OUT/'step7_summary.csv'
        meta_json = OUT/'step7_run_metadata.json'
        summary = (final.groupBy('final_outcome_category','precision_category',
                                 'HIP_flag','PPS_flag')
                        .agg(F.count('*').alias('episode_rows')))
        final.toPandas().to_csv(out_csv,index=False,encoding='utf-8-sig')
        summary.toPandas().to_csv(summary_csv,index=False,encoding='utf-8-sig')
        report = {
          'executed_utc':datetime.now(timezone.utc).isoformat(),
          'source':SOURCE.name,
          'functions':['get_timing_concepts','episodes_with_gestational_timing_info',
                       'merged_episodes_with_metadata'],
          'input_merged_episode_rows':merged.count(),
          'timing_evidence_rows':timing_evidence.count(),
          'episodes_with_timing_evidence':inferred.count(),
          'final_episode_rows':rows,
          'input_files':[MERGED_CSV.name,PPS_XLSX.name,TERM_XLSX.name],
          'compatibility_fixes':['literal prefix regex instead of unescaped alternation',
             'Spark4 try_cast invalid gestational values to null',
             'date-null type rather than empty string',
             'null date check instead of empty-string equality',
             'zero-safe diagnostic overlap percentage'],
          'clinical_concept_pushdown':True,
          'read_only_postgresql':True,
          'source_files_modified':False,
          'data_partner_id_note':'Step 6 uses mhf_SINGLE_SITE_PROXY; not real site ID',
          'export_contains_patient_level_dates_and_ids':True,
        }
        meta_json.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
        print('\n===== STEP 7 RESULTS =====',flush=True)
        print('Final pregnancy episode rows:',rows)
        print('Summary groups:',summary.count())
        print('Saved:',out_csv)
        print('Saved:',summary_csv)
        print('Saved:',meta_json)
        print('No database writes; original source unchanged.')
    finally:
        if opts is not None:
            opts.pop('password',None)
        try:
            spark.stop()
            print('Spark stopped; JDBC sessions released.')
        except Exception as exc:
            print('Spark shutdown warning:',repr(exc))

if __name__=='__main__':
    main()
