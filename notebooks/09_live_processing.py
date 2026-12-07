# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Traitement streaming (Auto Loader)
# MAGIC Lit les nouveaux fichiers de `raw_landing/live/` avec Auto Loader (`cloudFiles`), en
# MAGIC `trigger(availableNow=True)` : seul mode accepté sur serverless. Le job relance ce notebook
# MAGIC toutes les 15 min, ce qui donne un flux quasi temps réel, avec checkpoint (chaque fichier est lu une seule fois).
# MAGIC
# MAGIC Sorties : `bronze.live_openaq_raw`, `bronze.live_meteo_raw` (append),
# MAGIC `silver.live_measurements` (MERGE, dédoublonné), vues `gold.v_live_*` pour le dashboard.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")
LIVE = f"/Volumes/{CATALOG}/bronze/raw_landing/live"

AQ_SCHEMA = StructType([StructField("sensor_id", IntegerType()), StructField("location_id", IntegerType()),
    StructField("city", StringType()), StructField("parameter_name", StringType()), StructField("units", StringType()),
    StructField("value", DoubleType()), StructField("measured_at", StringType()),
    StructField("fetched_at", StringType()), StructField("run_id", StringType())])
WX_SCHEMA = StructType([StructField("city", StringType()), StructField("observed_at", StringType()),
    StructField("temperature_c", DoubleType()), StructField("humidity_pct", DoubleType()),
    StructField("wind_speed_kmh", DoubleType()), StructField("precipitation_mm", DoubleType()),
    StructField("fetched_at", StringType()), StructField("run_id", StringType())])

def ingest(source, schema, table):
    q = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
         .schema(schema).load(f"{LIVE}/{source}")
         .withColumn("_ingestion_date", F.current_timestamp())
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .withColumn("_batch_id", F.col("run_id"))
         .writeStream.option("checkpointLocation", f"{LIVE}/_checkpoints/{table}")
         .trigger(availableNow=True).toTable(f"{CATALOG}.bronze.{table}"))
    q.awaitTermination()
    print(table, "->", q.lastProgress["numInputRows"] if q.lastProgress else 0, "nouvelles lignes")

ingest("openaq", AQ_SCHEMA, "live_openaq_raw")
ingest("meteo", WX_SCHEMA, "live_meteo_raw")

# COMMAND ----------

# MAGIC %md ## Silver : mesures live dédoublonnées, enrichies avec la météo la plus récente

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.live_measurements (
  sensor_id INT, location_id INT, city STRING, parameter_name STRING, units STRING,
  value DOUBLE, measured_at TIMESTAMP, fetched_at TIMESTAMP,
  temperature_c DOUBLE, humidity_pct DOUBLE, wind_speed_kmh DOUBLE, _processed_at TIMESTAMP)
CLUSTER BY (measured_at)""")

spark.sql(f"""
MERGE INTO {CATALOG}.silver.live_measurements t
USING (
  WITH aq AS (
    SELECT *, to_timestamp(measured_at) AS m_ts, to_timestamp(fetched_at) AS f_ts
    FROM {CATALOG}.bronze.live_openaq_raw
    WHERE value IS NOT NULL AND value >= 0
    QUALIFY row_number() OVER (PARTITION BY sensor_id, measured_at ORDER BY fetched_at DESC) = 1),
  wx AS (
    SELECT * FROM {CATALOG}.bronze.live_meteo_raw
    QUALIFY row_number() OVER (PARTITION BY city ORDER BY fetched_at DESC) = 1)
  SELECT aq.sensor_id, aq.location_id, aq.city, aq.parameter_name, aq.units, aq.value,
         aq.m_ts AS measured_at, aq.f_ts AS fetched_at,
         wx.temperature_c, wx.humidity_pct, wx.wind_speed_kmh, current_timestamp() AS _processed_at
  FROM aq LEFT JOIN wx USING (city)) s
ON t.sensor_id = s.sensor_id AND t.measured_at = s.measured_at
WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md ## Gold : vues du dashboard live

# COMMAND ----------

C = CATALOG
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.v_live_latest AS
SELECT m.city, m.location_id, s.station_name, s.latitude, s.longitude, m.parameter_name AS pollutant_code,
       m.value, m.measured_at, p.who_daily_limit, m.value > p.who_daily_limit AS exceeds_who,
       round((unix_timestamp(current_timestamp()) - unix_timestamp(m.measured_at)) / 60) AS age_minutes
FROM {C}.silver.live_measurements m
LEFT JOIN {C}.gold.dim_station s ON s.station_id = m.location_id
LEFT JOIN {C}.gold.dim_pollutant p ON p.pollutant_code = m.parameter_name
QUALIFY row_number() OVER (PARTITION BY m.sensor_id ORDER BY m.measured_at DESC) = 1""")

spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.v_live_city_now AS
SELECT city, pollutant_code, round(avg(value), 1) AS avg_value, max(value) AS max_value,
       count(*) AS nb_capteurs, sum(CAST(exceeds_who AS INT)) AS nb_au_dessus_oms, max(measured_at) AS derniere_mesure
FROM {C}.gold.v_live_latest WHERE age_minutes <= 360 GROUP BY ALL""")

spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.v_live_timeline AS
SELECT date_trunc('HOUR', measured_at) AS heure, city, parameter_name AS pollutant_code,
       round(avg(value), 1) AS avg_value, count(*) AS nb
FROM {C}.silver.live_measurements
WHERE measured_at >= current_timestamp() - INTERVAL 48 HOURS GROUP BY ALL""")

spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.v_live_weather_now AS
SELECT city, to_timestamp(observed_at) AS observed_at, temperature_c, humidity_pct, wind_speed_kmh, precipitation_mm
FROM {C}.bronze.live_meteo_raw
QUALIFY row_number() OVER (PARTITION BY city ORDER BY fetched_at DESC) = 1""")

# Fraîcheur du pipeline : la carte qui montre que tout bouge pendant la démo
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.v_live_pipeline_status AS
SELECT max(to_timestamp(fetched_at)) AS dernier_run,
       round((unix_timestamp(current_timestamp()) - unix_timestamp(max(to_timestamp(fetched_at)))) / 60) AS minutes_depuis_dernier_run,
       count(DISTINCT run_id) AS nb_runs, count(*) AS nb_lignes_bronze_live,
       (SELECT count(*) FROM {C}.silver.live_measurements) AS nb_mesures_live,
       (SELECT max(measured_at) FROM {C}.silver.live_measurements) AS derniere_mesure_capteur
FROM {C}.bronze.live_openaq_raw""")

display(spark.table(f"{C}.gold.v_live_pipeline_status"))
