
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    countDistinct,
    sum as spark_sum,
    avg,
    datediff,
    to_date
)

# Project paths
BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"


def main():

    # Create Spark session
    spark = (
        SparkSession.builder
        .appName("PatientDischargeAnalytics")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # Read CSV files
    admissions = spark.read.csv(
        str(DATA_DIR / "admissions.csv"),
        header=True,
        inferSchema=True
    )

    treatments = spark.read.csv(
        str(DATA_DIR / "treatments.csv"),
        header=True,
        inferSchema=True
    )

    billing = spark.read.csv(
        str(DATA_DIR / "billing.csv"),
        header=True,
        inferSchema=True
    )

    # Calculate length of stay
    admissions = admissions.withColumn(
        "length_of_stay",
        datediff(
            to_date(col("discharge_date")),
            to_date(col("admission_date"))
        )
    )

    # Aggregate treatment data by admission
    treatment_summary = (
        treatments
        .groupBy("admission_id")
        .agg(
            spark_sum("treatment_cost").alias("total_treatment_cost"),
            countDistinct("service_type").alias("total_services")
        )
    )

    # Join admissions, treatments and billing
    patient_analytics = (
        admissions
        .join(treatment_summary, "admission_id", "left")
        .join(billing, "admission_id", "left")
    )

    # Department-wise analytics
    department_summary = (
        patient_analytics
        .groupBy("department")
        .agg(
            countDistinct("admission_id").alias("total_admissions"),
            avg("length_of_stay").alias("avg_length_of_stay"),
            spark_sum("bill_amount").alias("total_billing"),
            spark_sum("total_treatment_cost").alias("total_treatment_cost")
        )
    )

    # Create output folder
    OUTPUT_DIR.mkdir(exist_ok=True)

    # Save results as CSV files
    patient_analytics.toPandas().to_csv(
        OUTPUT_DIR / "patient_analytics.csv",
        index=False
    )

    department_summary.toPandas().to_csv(
        OUTPUT_DIR / "department_summary.csv",
        index=False
    )

    # Display results
    print("\nPATIENT ANALYTICS")
    patient_analytics.show(truncate=False)

    print("\nDEPARTMENT SUMMARY")
    department_summary.show(truncate=False)

    print("\nProject executed successfully!")
    print("Output files saved in:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
