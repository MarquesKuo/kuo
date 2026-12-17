import os
import sys

# Automatically configure PySpark Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

"""Local Step 1 demonstration using real Matcho_concepts.xlsx and MOCK vocabulary.

This tests the original GitHub concept-mapping functions; it does NOT reproduce
real OMOP vocabulary mapping until actual concept / concept_relationship tables
are supplied. Does not read or write patient data.

Run from the folder containing the original Step 1 .py file and Excel workbook:
  python run_step1_demo.py
"""
from pathlib import Path
import importlib.util
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, StringType

BASE = Path(__file__).resolve().parent
SOURCE = BASE / '1_Map_external_concepts_to_standard_OMOP_concepts.py'
EXCEL = BASE / 'Matcho_concepts.xlsx'

spec = importlib.util.spec_from_file_location('pregnancy_step1', SOURCE)
step1 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(step1)

spark = SparkSession.builder.master('local[2]').appName('HIPPS-Step1-Demo').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
try:
    raw = pd.read_excel(EXCEL, usecols=['concept_id', 'category'])
    raw = raw.dropna(subset=['concept_id', 'category'])
    raw['concept_id'] = raw['concept_id'].astype('int64')
    matcho_schema = StructType([
        StructField('concept_id', LongType(), False),
        StructField('category', StringType(), False),
    ])
    matcho = spark.createDataFrame(
        [(int(r.concept_id), str(r.category)) for r in raw.itertuples(index=False)],
        schema=matcho_schema,
    )
    print('Excel rows:', matcho.count())

    # Illustrative MOCK vocab entries. Two IDs come from uploaded Excel; 9999999 is fake.
    # One concept is already standard; the other maps to a fabricated standard ID.
    concept_schema = StructType([
        StructField('concept_id', LongType(), False),
        StructField('concept_name', StringType(), False),
        StructField('standard_concept', StringType(), True),
    ])
    concept = spark.createDataFrame([
        (4014295, 'Single live birth (mock vocabulary)', 'S'),
        (2211749, 'Ultrasound pregnant uterus (mock vocabulary)', None),
        (9999999, 'FAKE standard concept for demonstration', 'S'),
    ], schema=concept_schema)

    relationship_schema = StructType([
        StructField('concept_id_1', LongType(), False),
        StructField('concept_id_2', LongType(), False),
        StructField('relationship_id', StringType(), False),
        StructField('valid_start_date', StringType(), True),
        StructField('valid_end_date', StringType(), True),
        StructField('invalid_reason', StringType(), True),
    ])
    relationship = spark.createDataFrame([
        (2211749, 9999999, 'Maps to', None, None, None),
    ], schema=relationship_schema)

    existing = step1.concepts_in_enclave(matcho, concept)
    nonstandard = step1.filter_non_standard(existing)
    standard = step1.filter_standard(existing)
    mapped = step1.map_to_standard(nonstandard, relationship)
    mapped_standard = step1.get_standard_columns(mapped, concept)
    output = step1.combine_tables(mapped_standard, standard)

    print('Results from original Step 1 functions (MOCK vocabulary):')
    output.select('concept_id', 'category', 'concept_name', 'standard_concept').show(truncate=False)
    print('Expected: concept IDs 4014295 and 9999999. The latter is FAKE.')
finally:
    spark.stop()
