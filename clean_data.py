
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"

OUTPUT_DIR.mkdir(exist_ok=True)

spark = (
    SparkSession.builder
    .appName("CleanHealthcareData")
    .master("local[2]")
    .getOrCreate()
)

# Read admissions data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(DATA_DIR / "admissions.csv"))
)

print("Original Records:", df.count())

# Remove duplicate admission IDs
clean_df = df.dropDuplicates(["admission_id"])

# Remove extra spaces from text columns
clean_df = (
    clean_df
    .withColumn("patient_id", F.trim(F.col("patient_id")))
    .withColumn("department", F.trim(F.col("department")))
    .withColumn("status", F.trim(F.col("status")))
)

# Separate valid and rejected records
valid_df = clean_df.filter(
    F.col("admission_id").isNotNull() &
    F.col("patient_id").isNotNull()
)

rejected_df = clean_df.filter(
    F.col("admission_id").isNull() |
    F.col("patient_id").isNull()
)

print("Clean Records:", valid_df.count())
print("Rejected Records:", rejected_df.count())

# Save output
valid_df.toPandas().to_csv(
    str(OUTPUT_DIR / "cleaned_admissions.csv"),
    index=False
)

rejected_df.toPandas().to_csv(
    str(OUTPUT_DIR / "rejected_admissions.csv"),
    index=False
)

print("Data Cleaning Completed!")


clean_df.show()

spark.stop()
