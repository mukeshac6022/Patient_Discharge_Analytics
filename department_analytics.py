
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / "output"

spark = (
    SparkSession.builder
    .appName("DepartmentAnalytics")
    .master("local[2]")
    .getOrCreate()
)

# Read final patient analytics
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "final_patient_analytics.csv"))
)

# Department-wise aggregation
department_summary = (
    df.groupBy("department")
    .agg(
        F.countDistinct("admission_id").alias("total_admissions"),
        F.round(F.avg("length_of_stay"), 2).alias("avg_length_of_stay"),
        F.sum("bill_amount").alias("total_billing"),
        F.sum("total_treatment_cost").alias("total_treatment_cost"),
        F.sum(
            F.when(F.col("payment_status") == "Pending", 1).otherwise(0)
        ).alias("pending_payments")
    )
)

print("Department-wise Analytics:")
department_summary.show(truncate=False)

# Save department summary
department_summary.toPandas().to_csv(
    str(OUTPUT_DIR / "department_summary_final.csv"),
    index=False
)

print("Department Analytics Completed!")

spark.stop()
