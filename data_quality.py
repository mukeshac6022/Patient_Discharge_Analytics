from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"

spark = (
    SparkSession.builder
    .appName("DataQuality")
    .master("local[2]")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(DATA_DIR / "admissions.csv"))
)

# Check duplicate admission IDs
duplicates = (
    df.groupBy("admission_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate Admissions:")
duplicates.show()

# Check missing patient IDs
missing_patients = df.filter(
    F.col("patient_id").isNull()
)

print("Missing Patient IDs:")
missing_patients.show()

spark.stop()