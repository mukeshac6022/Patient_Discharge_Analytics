
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"

spark = (
    SparkSession.builder
    .appName("FinalProjectValidation")
    .master("local[2]")
    .getOrCreate()
)

# Read source and final data
source = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(DATA_DIR / "admissions.csv"))
)

final_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "final_patient_analytics.csv"))
)

reconciliation = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "billing_reconciliation.csv"))
)

print("\n========== FINAL VALIDATION ==========")

# 1. Record count validation
source_count = source.count()
target_count = final_df.count()

print("Source Records:", source_count)
print("Target Records:", target_count)
print("Record Count Match:", source_count == target_count)

# 2. Duplicate admission check
duplicates = (
    final_df.groupBy("admission_id")
    .count()
    .filter(F.col("count") > 1)
)

print("\nDuplicate Admission Records:")
duplicates.show()

# 3. Missing patient ID check
missing_patients = final_df.filter(
    F.col("patient_id").isNull()
)

print("Missing Patient IDs:", missing_patients.count())

# 4. Billing mismatch check
mismatches = reconciliation.filter(
    F.col("reconciliation_status") == "Mismatch"
)

print("Billing Mismatches:", mismatches.count())

# 5. Required output file checks
required_files = [
    "cleaned_admissions.csv",
    "cleaned_treatments.csv",
    "cleaned_billing.csv",
    "final_patient_analytics.csv",
    "department_summary_final.csv",
    "billing_reconciliation.csv",
    "billing_mismatches.csv"
]

print("\nOutput File Validation:")

for filename in required_files:
    file_path = OUTPUT_DIR / filename
    print(filename, ":", "EXISTS" if file_path.exists() else "MISSING")

print("\n========== VALIDATION COMPLETED ==========")

spark.stop()
