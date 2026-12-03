from pathlib import Path
from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"

spark = (
    SparkSession.builder
    .appName("ViewPatientData")
    .master("local[2]")
    .getOrCreate()
)

files = [
    "admissions.csv",
    "treatments.csv",
    "billing.csv"
]

for filename in files:
    print("\n==========", filename, "==========")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(DATA_DIR / filename))
    )

    print("Schema:")
    df.printSchema()

    print("All Data:")
    df.show(100, truncate=False)

    print("Total Rows:", df.count())
    
    
    
    

spark.stop()