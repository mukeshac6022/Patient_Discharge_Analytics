
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"

OUTPUT_DIR.mkdir(exist_ok=True)

spark = (
    SparkSession.builder
    .appName("CleanTreatmentsBilling")
    .master("local[2]")
    .getOrCreate()
)

# -------------------------------
# 1. Read Treatments Data
# -------------------------------

treatments = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(DATA_DIR / "treatments.csv"))
)

print("Original Treatment Records:", treatments.count())

# Remove exact duplicate rows
clean_treatments = treatments.dropDuplicates()

# Separate valid and rejected records
valid_treatments = clean_treatments.filter(
    F.col("admission_id").isNotNull() &
    F.col("treatment_cost").isNotNull() &
    (F.col("treatment_cost") >= 0)
)

rejected_treatments = clean_treatments.filter(
    F.col("admission_id").isNull() |
    F.col("treatment_cost").isNull() |
    (F.col("treatment_cost") < 0)
)

print("Valid Treatment Records:", valid_treatments.count())
print("Rejected Treatment Records:", rejected_treatments.count())

valid_treatments.toPandas().to_csv(
    str(OUTPUT_DIR / "cleaned_treatments.csv"),
    index=False
)

rejected_treatments.toPandas().to_csv(
    str(OUTPUT_DIR / "rejected_treatments.csv"),
    index=False
)

# -------------------------------
# 2. Read Billing Data
# -------------------------------

billing = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(DATA_DIR / "billing.csv"))
)

print("Original Billing Records:", billing.count())

# Remove exact duplicate rows
clean_billing = billing.dropDuplicates()

# Separate valid and rejected records
valid_billing = clean_billing.filter(
    F.col("admission_id").isNotNull() &
    F.col("bill_amount").isNotNull() &
    (F.col("bill_amount") >= 0)
)

rejected_billing = clean_billing.filter(
    F.col("admission_id").isNull() |
    F.col("bill_amount").isNull() |
    (F.col("bill_amount") < 0)
)

print("Valid Billing Records:", valid_billing.count())
print("Rejected Billing Records:", rejected_billing.count())

valid_billing.toPandas().to_csv(
    str(OUTPUT_DIR / "cleaned_billing.csv"),
    index=False
)

rejected_billing.toPandas().to_csv(
    str(OUTPUT_DIR / "rejected_billing.csv"),
    index=False
)

print("Treatments and Billing Cleaning Completed!")

spark.stop()
