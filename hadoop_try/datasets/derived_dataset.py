from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# --------------------
# 0) Spark Session
# --------------------
spark = SparkSession.builder \
    .appName("ClimateMasterETL") \
    .getOrCreate()

# --------------------
# 1) Load datasets
# --------------------
weather    = spark.read.csv("/datasets/yearly_dataset(final)/weather_yearly_2001_2023.csv", header=True, inferSchema=True)
tree_cover = spark.read.csv("/datasets/yearly_dataset(final)/tree_cover_2001_2023.csv", header=True, inferSchema=True)
co2        = spark.read.csv("/datasets/yearly_dataset(final)/co2_2001_2023.csv", header=True, inferSchema=True)

# --------------------
# 2) Standardize units
# --------------------
weather = weather.withColumn("Sunshine_Duration", F.col("Sunshine_Duration") / 3600.0)

# --------------------
# 3) CO2 unit harmonization
# --------------------
co2_stats = co2.select(F.max("co2").alias("max_co2")).collect()[0]
max_co2 = co2_stats["max_co2"]

if max_co2 < 1_000:  # Probably Gt → convert to Mt
    for col in ["co2", "coal_co2", "oil_co2", "gas_co2", "cement_co2"]:
        if col in co2.columns:
            co2 = co2.withColumn(col, F.col(col) * 1_000)
elif max_co2 > 1_000_000:  # Probably tonnes → convert to Mt
    for col in ["co2", "coal_co2", "oil_co2", "gas_co2", "cement_co2"]:
        if col in co2.columns:
            co2 = co2.withColumn(col, F.col(col) / 1_000_000)

# --------------------
# 4) Column renames for join
# --------------------
co2 = co2.withColumnRenamed("year", "Year").withColumnRenamed("country", "Country")
tree_cover = tree_cover.withColumnRenamed("tree_cover_loss__year", "Year")

# --------------------
# 5) Join datasets
# --------------------
master = weather.join(co2, on=["Country", "Year"], how="inner") \
                .join(tree_cover, on=["Country", "Year"], how="inner")

# --------------------
# 6) Derive base metrics
# --------------------
if set(["co2", "population"]).issubset(master.columns):
    master = master.withColumn("co2_per_capita_calc", (F.col("co2") * 1_000_000) / F.col("population"))

window_spec = Window.partitionBy("Country").orderBy("Year")

if "co2" in master.columns:
    master = master.withColumn("co2_growth_abs", F.col("co2") - F.lag("co2").over(window_spec))
    master = master.withColumn("co2_growth_prct", (F.col("co2") / F.lag("co2").over(window_spec) - 1) * 100)
    master = master.withColumn("co2_change_pct", F.col("co2_growth_prct"))

if set(["co2", "gdp"]).issubset(master.columns):
    master = master.withColumn("co2_per_gdp_kg_per_intl$", (F.col("co2") * 1_000_000_000) / F.col("gdp"))

if set(["tree_cover_loss__ha", "tree_cover_extent_2000__ha"]).issubset(master.columns):
    master = master.withColumn("deforestation_pct", (F.col("tree_cover_loss__ha") / F.col("tree_cover_extent_2000__ha")) * 100)

if "Temp_Mean" in master.columns:
    baseline = (
        master.filter((F.col("Year") >= 2001) & (F.col("Year") <= 2005))
              .groupBy("Country")
              .agg(F.avg("Temp_Mean").alias("baseline_temp"))
    )
    master = master.join(baseline, on="Country", how="left")
    master = master.withColumn("temp_anomaly", F.col("Temp_Mean") - F.col("baseline_temp"))

# --------------------
# 7) Advanced metrics for business problems
# --------------------

# ---- Climate Risk Index ----
window_year = Window.partitionBy("Year")

if set(["co2_per_capita_calc", "deforestation_pct", "temp_anomaly"]).issubset(master.columns):
    master = master.withColumn("co2_per_capita_norm",
                               (F.col("co2_per_capita_calc") - F.min("co2_per_capita_calc").over(window_year)) /
                               (F.max("co2_per_capita_calc").over(window_year) - F.min("co2_per_capita_calc").over(window_year)))
    
    master = master.withColumn("deforestation_pct_norm",
                               (F.col("deforestation_pct") - F.min("deforestation_pct").over(window_year)) /
                               (F.max("deforestation_pct").over(window_year) - F.min("deforestation_pct").over(window_year)))
    
    master = master.withColumn("temp_anomaly_norm",
                               (F.col("temp_anomaly") - F.min("temp_anomaly").over(window_year)) /
                               (F.max("temp_anomaly").over(window_year) - F.min("temp_anomaly").over(window_year)))
    
    master = master.withColumn("climate_risk_index",
                               0.4*F.col("co2_per_capita_norm") +
                               0.3*F.col("deforestation_pct_norm") +
                               0.3*F.col("temp_anomaly_norm"))

# ---- CO2 Spike Detection ----
if "co2_growth_prct" in master.columns:
    master = master.withColumn("co2_spike_alert",
                               F.when(F.col("co2_growth_prct") > 10, 1).otherwise(0))

# ---- Deforestation Impact ----
if set(["deforestation_pct", "co2"]).issubset(master.columns):
    master = master.withColumn("deforestation_contribution_index",
                               F.when(F.col("co2") > 0, F.col("deforestation_pct") / F.col("co2")).otherwise(0))

# ---- Weather Pattern Shifts ----
if set(["Temp_Max", "baseline_temp"]).issubset(master.columns):
    master = master.withColumn("heatwave_indicator",
                               F.when(F.col("Temp_Max") > (F.col("baseline_temp") + 2), 1).otherwise(0))

if "Precipitation_Sum" in master.columns:
    window_country = Window.partitionBy("Country")
    master = master.withColumn("precipitation_anomaly",
                               F.col("Precipitation_Sum") - F.avg("Precipitation_Sum").over(window_country))

# --------------------
# 8) Save transformed dataset
# --------------------
master.orderBy("Country", "Year") \
      .coalesce(1) \
      .write \
      .option("header", True) \
      .option("nullValue", "null") \
      .csv("/datasets/master_climate_transformed_final")

print("Transformation complete. File saved to /datasets/master_climate_transformed_final")
