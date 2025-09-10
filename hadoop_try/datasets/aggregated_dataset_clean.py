# etl_pipeline_pyspark.py
# Pure PySpark ETL pipeline (no Hadoop / no Spark cluster needed)
# Run: python etl_pipeline_pyspark.py

import os
import shutil
import glob
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

# -------------------------
# Helpers
# -------------------------
def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)

def write_single_csv(df, final_path: str):
    """
    Save PySpark DataFrame to a single CSV file with a specific filename.
    """
    temp_dir = final_path + "_tmpdir"
    if os.path.exists(final_path):
        os.remove(final_path)
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)

    (df.coalesce(1)
       .write
       .mode("overwrite")
       .option("header", "true")
       .csv(temp_dir))

    part_file = glob.glob(os.path.join(temp_dir, "part-*.csv"))[0]
    shutil.move(part_file, final_path)
    shutil.rmtree(temp_dir)

# -------------------------
# Spark session (local mode)
# -------------------------
spark = (
    SparkSession.builder
    .appName("Climate_ETL_PySpark")
    .master("local[*]")   
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# -------------------------
# Input paths
# -------------------------
TREE_COVER_IN = "/datasets/consolidated_tree_cover_cleaned.csv"
CO2_IN        = "/datasets/updated_transformed_owid_co2_data.csv"
WEATHER_IN    = "/datasets/weather_data.csv"

# -------------------------
# Output paths
# -------------------------
ensure_dir("/datasets/filtered_datasets")
ensure_dir("/datasets/yearly_dataset(final)")

FILTERED_TREE_OUT   = "/datasets/filtered_datasets/filtered_tree_cover.csv"
FILTERED_CO2_OUT    = "/datasets/filtered_datasets/filtered_co2_data.csv"
FILTERED_WEATH_OUT  = "/datasets/filtered_datasets/filtered_weather_data.csv"

WEATHER_YEARLY_OUT  = "/datasets/yearly_dataset(final)/weather_yearly_2001_2023.csv"
TREE_YEARLY_OUT     = "/datasets/yearly_dataset(final)/tree_cover_2001_2023.csv"
CO2_YEARLY_OUT      = "/datasets/yearly_dataset(final)/co2_2001_2023.csv"

YEAR_MIN, YEAR_MAX = 2001, 2023

# -------------------------
# Load datasets
# -------------------------
tree_cover = (
    spark.read.option("header", "true").csv(TREE_COVER_IN)
    .withColumn("tree_cover_loss__year", F.col("tree_cover_loss__year").cast(DoubleType()))
)

co2 = (
    spark.read.option("header", "true").csv(CO2_IN)
    .withColumn("year", F.col("year").cast(IntegerType()))
    .withColumn("co2", F.col("co2").cast(DoubleType()))
    .withColumn("population", F.col("population").cast(DoubleType()))
)

weather_daily = (
    spark.read.option("header", "true").csv(WEATHER_IN)
    .withColumn("Date", F.to_date(F.col("Date"), "dd-MM-yyyy"))
    .withColumn("Temp_Max", F.col("Temp_Max").cast(DoubleType()))
    .withColumn("Temp_Min", F.col("Temp_Min").cast(DoubleType()))
    .withColumn("Temp_Mean", F.col("Temp_Mean").cast(DoubleType()))
    .withColumn("Precipitation_Sum", F.col("Precipitation_Sum").cast(DoubleType()))
    .withColumn("Windspeed_Max", F.col("Windspeed_Max").cast(DoubleType()))
    .withColumn("Windgusts_Max", F.col("Windgusts_Max").cast(DoubleType()))
    .withColumn("Sunshine_Duration", F.col("Sunshine_Duration").cast(DoubleType()))
)

# -------------------------
# Weather daily → yearly
# -------------------------
weather_yearly = (
    weather_daily
    .withColumn("Year", F.year("Date"))
    .groupBy("Country", "Year")
    .agg(
        F.max("Temp_Max").alias("Temp_Max"),
        F.min("Temp_Min").alias("Temp_Min"),
        F.avg("Temp_Mean").alias("Temp_Mean"),
        F.avg("Precipitation_Sum").alias("Precipitation_Sum"),
        F.max("Windspeed_Max").alias("Windspeed_Max"),
        F.max("Windgusts_Max").alias("Windgusts_Max"),
        F.avg("Sunshine_Duration").alias("Sunshine_Duration")
    )
)

weather_yearly = weather_yearly.filter((F.col("Year") >= YEAR_MIN) & (F.col("Year") <= YEAR_MAX))

# -------------------------
# Filter Tree Cover & CO₂ by countries in weather
# -------------------------
weather_countries = weather_yearly.select("Country").distinct()

tree_cover_filtered = tree_cover.join(weather_countries, tree_cover["Country Name"] == weather_countries["Country"], "left_semi")
co2_filtered = co2.join(weather_countries, co2["country"] == weather_countries["Country"], "left_semi")

tree_cover_2001_2023 = tree_cover_filtered.filter(
    (F.col("tree_cover_loss__year") >= YEAR_MIN) & (F.col("tree_cover_loss__year") <= YEAR_MAX)
)
co2_2001_2023 = co2_filtered.filter((F.col("year") >= YEAR_MIN) & (F.col("year") <= YEAR_MAX))

weather_yearly = (
    weather_yearly
    .filter((F.col("Year") >= YEAR_MIN) & (F.col("Year") <= YEAR_MAX))
    .orderBy("Country", "Year")   # <-- added ordering
)

# -------------------------
# Save results
# -------------------------
write_single_csv(tree_cover_filtered, FILTERED_TREE_OUT)
write_single_csv(co2_filtered,       FILTERED_CO2_OUT)
write_single_csv(weather_yearly,     FILTERED_WEATH_OUT)

write_single_csv(weather_yearly, WEATHER_YEARLY_OUT)
write_single_csv(tree_cover_2001_2023, TREE_YEARLY_OUT)
write_single_csv(co2_2001_2023, CO2_YEARLY_OUT)

print("ETL complete (PySpark local only).")

spark.stop()
