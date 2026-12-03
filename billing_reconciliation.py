
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / "output"

spark = (
    SparkSession.builder
    .appName("BillingReconciliation")
    .master("local[2]")
    .getOrCreate()
)

# Read final integrated data
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "final_patient_analytics.csv"))
)

# Calculate difference
reconciliation = df.withColumn(
    "billing_difference",
    F.col("bill_amount") - F.col("total_treatment_cost")
)

# Identify matching and mismatching records
reconciliation = reconciliation.withColumn(
    "reconciliation_status",
    F.when(
        F.col("billing_difference") == 0,
        "Matched"
    ).otherwise("Mismatch")
)

print("Billing Reconciliation Report:")
reconciliation.select(
    "admission_id",
    "total_treatment_cost",
    "bill_amount",
    "billing_difference",
    "reconciliation_status"
).show(truncate=False)

# Separate mismatched records
mismatches = reconciliation.filter(
    F.col("billing_difference") != 0
)

print("Mismatched Records:")
mismatches.show(truncate=False)

# Save report
reconciliation.toPandas().to_csv(
    str(OUTPUT_DIR / "billing_reconciliation.csv"),
    index=False
)

mismatches.toPandas().to_csv(
    str(OUTPUT_DIR / "billing_mismatches.csv"),
    index=False
)

print("Billing Reconciliation Completed!")

spark.stop()

