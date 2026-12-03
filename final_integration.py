
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / "output"

spark = (
    SparkSession.builder
    .appName("FinalDataIntegration")
    .master("local[2]")
    .getOrCreate()
)

# Read cleaned datasets
admissions = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "cleaned_admissions.csv"))
)

treatments = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "cleaned_treatments.csv"))
)

billing = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(str(OUTPUT_DIR / "cleaned_billing.csv"))
)

# Aggregate treatments by admission_id
treatment_summary = (
    treatments
    .groupBy("admission_id")
    .agg(
        F.sum("treatment_cost").alias("total_treatment_cost"),
        F.countDistinct("service_type").alias("total_services")
    )
)

# Join admissions with treatments
patient_data = admissions.join(
    treatment_summary,
    on="admission_id",
    how="left"
)

# Join billing data
final_data = patient_data.join(
    billing,
    on="admission_id",
    how="left"
)

# Calculate length of stay
final_data = final_data.withColumn(
    "length_of_stay",
    F.datediff(
        F.to_date("discharge_date"),
        F.to_date("admission_date")
    )
)

# Replace missing treatment totals with zero
final_data = final_data.fillna({
    "total_treatment_cost": 0,
    "total_services": 0
})

# Show final data
print("Final Patient Analytics:")
final_data.show(truncate=False)

print("Total Final Records:", final_data.count())

# Save final output
final_data.toPandas().to_csv(
    str(OUTPUT_DIR / "final_patient_analytics.csv"),
    index=False
)

print("Final Data Integration Completed!")

spark.stop()
