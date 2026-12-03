
from pathlib import Path
from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"

spark = (
    SparkSession.builder
    .appName("SelectExample")
    .master("local[2]")
    .getOrCreate()
)

admissions = spark.read.csv(
    str(DATA_DIR / "admissions.csv"),
    header=True,
    inferSchema=True
)

admissions.select("patient_id","department").show


spark.stop()