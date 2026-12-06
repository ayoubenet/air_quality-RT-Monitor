# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Transformation Silver
# MAGIC Typage, nettoyage du CSV, dédoublonnage sur clés, nulls → 0.0 (`is_value_imputed`), jointure météo
# MAGIC → `silver.stations`, `silver.sensors`, `silver.measurements`, `silver.weather_hourly`, `silver.air_quality_enriched`.

# COMMAND ----------

from pyspark.sql import functions as F, Window as W
dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")
b, s = f"{CATALOG}.bronze", f"{CATALOG}.silver"

# COMMAND ----------

# --- Stations (CSV sale) ---
raw = spark.table(f"{b}.stations_cities_raw")
print("stations brutes :", raw.count())
country_map = F.create_map(F.lit("FRANCE"), F.lit("FR"), F.lit("SPAIN"), F.lit("ES"),
                           F.lit("GERMANY"), F.lit("DE"), F.lit("TUNISIA"), F.lit("TN"))
c = F.upper(F.trim("country"))
st = (raw
  .withColumn("station_id", F.col("station_id").cast("int"))
  .withColumn("city", F.initcap(F.trim("city")))
  .withColumn("country_code", F.coalesce(country_map[c], c))
  .withColumn("latitude", F.regexp_replace("latitude", ",", ".").cast("double"))
  .withColumn("longitude", F.regexp_replace("longitude", ",", ".").cast("double"))
  .withColumn("population", F.regexp_replace("population", "[^0-9]", "").cast("bigint"))
  .withColumn("commissioning_date", F.coalesce(
      F.try_to_date("commissioning_date", "yyyy-MM-dd"),
      F.try_to_date("commissioning_date", "dd/MM/yyyy"),
      F.try_to_date("commissioning_date", "yyyy/MM/dd")))
  .filter(F.col("station_id").isNotNull()))
# garder la ligne la plus complète par station_id
score = sum(F.col(x).isNotNull().cast("int") for x in ["latitude", "population", "commissioning_date", "country_code"])
w = W.partitionBy("station_id").orderBy(score.desc())
st = st.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
st.select("station_id", F.trim("station_name").alias("station_name"), "city", "country_code",
          F.trim("region").alias("region"), "latitude", "longitude", "population",
          "commissioning_date", "_batch_id") \
  .withColumn("_processed_at", F.current_timestamp()) \
  .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{s}.stations")

# COMMAND ----------

# --- Capteurs ---
spark.table(f"{b}.openaq_locations_raw").select(
    F.col("sensor_id").cast("int"), F.col("location_id").cast("int").alias("station_id"),
    "parameter_name", F.col("parameter_units").alias("units")).dropDuplicates(["sensor_id"]) \
  .write.mode("overwrite").saveAsTable(f"{s}.sensors")

# COMMAND ----------

# --- Mesures ---
m = (spark.table(f"{b}.openaq_measurements_raw")
  .withColumn("measured_at", F.to_timestamp("datetime_from_utc"))
  .withColumn("value", F.col("value").cast("double"))
  .withColumn("is_value_imputed", F.col("value").isNull() | (F.col("value") < 0))
  .withColumn("value", F.when(F.col("is_value_imputed"), F.lit(0.0)).otherwise(F.col("value")))
  .withColumn("date_key", F.to_date("measured_at"))
  .withColumn("hour", F.hour("measured_at")))
wm = W.partitionBy("sensor_id", "measured_at").orderBy(F.col("_ingestion_date").desc())
m = (m.withColumn("rn", F.row_number().over(wm)).filter("rn = 1")
      .select(F.col("sensor_id").cast("int"), F.col("location_id").cast("int").alias("station_id"),
              "parameter_name", "units", "value", "is_value_imputed", "measured_at",
              "date_key", "hour", "_batch_id")
      .withColumn("_processed_at", F.current_timestamp()))
m.write.mode("overwrite").saveAsTable(f"{s}.measurements")

# COMMAND ----------

# --- Météo ---
wx = (spark.table(f"{b}.openmeteo_weather_raw")
  .withColumn("observed_at", F.to_timestamp("time"))
  .select(F.initcap("city").alias("city"), "observed_at",
          F.col("temperature_2m").cast("double").alias("temperature_c"),
          F.col("relative_humidity_2m").cast("double").alias("humidity_pct"),
          F.col("wind_speed_10m").cast("double").alias("wind_speed_kmh"),
          F.coalesce(F.col("precipitation").cast("double"), F.lit(0.0)).alias("precipitation_mm"),
          "_ingestion_date")
  .withColumn("rn", F.row_number().over(W.partitionBy("city", "observed_at").orderBy(F.col("_ingestion_date").desc())))
  .filter("rn = 1").drop("rn", "_ingestion_date"))
wx.write.mode("overwrite").saveAsTable(f"{s}.weather_hourly")

# COMMAND ----------

# --- Enrichissement (jointure API complémentaire) ---
stations = spark.table(f"{s}.stations").select("station_id", "city", "country_code")
enriched = (m.join(stations, "station_id", "left")
  .join(wx.withColumnRenamed("city", "wx_city"),
        (F.col("city") == F.col("wx_city")) & (F.col("measured_at") == F.col("observed_at")), "left")
  .drop("wx_city", "observed_at"))
enriched.write.mode("overwrite").saveAsTable(f"{s}.air_quality_enriched")
# COMMAND ----------

# Preuve qualité : comptages après nettoyage / dédoublonnage
for t in ["stations", "sensors", "measurements", "weather_hourly", "air_quality_enriched"]:
    print(t, spark.table(f"{s}.{t}").count())
