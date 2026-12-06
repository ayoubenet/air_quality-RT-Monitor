# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingestion Bronze
# MAGIC OpenAQ v3 (mesures horaires PM2.5 / PM10 / NO2 / O3), Open-Meteo (météo horaire) et `stations_cities.csv`
# MAGIC → 4 tables Delta `bronze.*` avec les colonnes techniques `_ingestion_date`, `_source_api` / `_source_file`, `_batch_id`.
# MAGIC
# MAGIC Prérequis : secret scope `air_quality` / clé `openaq_api_key`, CSV déposé dans `raw_landing/stations_csv/`.

# COMMAND ----------

import requests, time, json, pandas as pd
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"
dbutils.widgets.text("batch_id", "manual")
dbutils.widgets.text("days_back", "30")
BATCH_ID = dbutils.widgets.get("batch_id")
DAYS_BACK = int(dbutils.widgets.get("days_back"))
API_KEY = dbutils.secrets.get("air_quality", "openaq_api_key")
HEADERS = {"X-API-Key": API_KEY}
BASE = "https://api.openaq.org/v3"
POLLUTANTS = {"pm25", "pm10", "no2", "o3"}
# Couverture OpenAQ faible en Tunisie : vérifier iso=TN, sinon garder les villes européennes
CITIES = {"Paris": (48.8566, 2.3522), "Lyon": (45.7640, 4.8357),
          "Marseille": (43.2965, 5.3698), "Madrid": (40.4168, -3.7038),
          "Barcelona": (41.3874, 2.1686), "Berlin": (52.5200, 13.4050),
          "Milan": (45.4642, 9.1900), "Tunis": (36.8065, 10.1815)}

# COMMAND ----------

def get(url, params=None):
    for attempt in range(5):
        r = requests.get(url, headers=HEADERS, params=params, timeout=30)
        if r.status_code == 429:
            time.sleep(60); continue
        r.raise_for_status(); time.sleep(1.1)
        return r.json()
    raise RuntimeError(f"Echec après 5 essais : {url}")

def add_tech_cols(df, source_col, source_val):
    return (df.withColumn("_ingestion_date", F.current_timestamp())
              .withColumn(source_col, F.lit(source_val))
              .withColumn("_batch_id", F.lit(BATCH_ID)))

# COMMAND ----------

# 1) Stations et capteurs
loc_rows = []
for city, (lat, lon) in CITIES.items():
    data = get(f"{BASE}/locations", {"coordinates": f"{lat},{lon}", "radius": 25000, "limit": 100})
    for loc in data["results"]:
        for s in loc.get("sensors", []):
            if s["parameter"]["name"] in POLLUTANTS:
                loc_rows.append({"location_id": str(loc["id"]), "location_name": loc["name"],
                    "locality": loc.get("locality"), "country_code": loc["country"]["code"],
                    "latitude": str(loc["coordinates"]["latitude"]), "longitude": str(loc["coordinates"]["longitude"]),
                    "sensor_id": str(s["id"]), "parameter_name": s["parameter"]["name"],
                    "parameter_units": s["parameter"]["units"], "city_query": city})
locs = spark.createDataFrame(pd.DataFrame(loc_rows))
add_tech_cols(locs, "_source_api", f"{BASE}/locations") \
    .write.mode("append").saveAsTable(f"{CATALOG}.bronze.openaq_locations_raw")

# COMMAND ----------

# 2) Mesures horaires
end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
start = end - timedelta(days=DAYS_BACK)
meas_rows = []
for r in loc_rows:
    page = 1
    while True:
        data = get(f"{BASE}/sensors/{r['sensor_id']}/measurements/hourly",
                   {"datetime_from": start.isoformat(), "datetime_to": end.isoformat(),
                    "limit": 1000, "page": page})
        res = data["results"]
        if not res: break
        for m in res:
            meas_rows.append({"sensor_id": r["sensor_id"], "location_id": r["location_id"],
                "parameter_name": m["parameter"]["name"], "units": m["parameter"]["units"],
                "value": None if m.get("value") is None else str(m["value"]),
                "datetime_from_utc": m["period"]["datetimeFrom"]["utc"],
                "datetime_to_utc": m["period"]["datetimeTo"]["utc"], "raw_json": json.dumps(m)})
        page += 1
# Trace brute dans le volume
dbutils.fs.put(f"{LANDING}/openaq_json/measurements_{BATCH_ID}.json", json.dumps(meas_rows), True)
meas = spark.createDataFrame(pd.DataFrame(meas_rows))
add_tech_cols(meas, "_source_api", f"{BASE}/sensors/{{id}}/measurements/hourly") \
    .write.mode("append").saveAsTable(f"{CATALOG}.bronze.openaq_measurements_raw")

# COMMAND ----------

# 3) Météo Open-Meteo (pas de clé)
METEO = "https://api.open-meteo.com/v1/forecast"
frows = []
for city, (lat, lon) in CITIES.items():
    w = requests.get(METEO, params={"latitude": lat, "longitude": lon, "timezone": "UTC",
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation",
        "past_days": min(DAYS_BACK + 1, 92), "forecast_days": 1}, timeout=30).json()
    h = pd.DataFrame(w["hourly"]).astype(str)
    h["city"], h["latitude"], h["longitude"] = city, str(lat), str(lon)
    frows.append(h)
weather = spark.createDataFrame(pd.concat(frows))
add_tech_cols(weather, "_source_api", METEO) \
    .write.mode("append").saveAsTable(f"{CATALOG}.bronze.openmeteo_weather_raw")

# COMMAND ----------

# 4) CSV stations (lu tel quel, tout en STRING)
CSV_PATH = f"{LANDING}/stations_csv/stations_cities.csv"
stations = spark.read.option("header", True).option("inferSchema", False).csv(CSV_PATH)
add_tech_cols(stations, "_source_file", CSV_PATH) \
    .write.mode("overwrite").saveAsTable(f"{CATALOG}.bronze.stations_cities_raw")
# COMMAND ----------

# Contrôle : volumes ingérés (≥ 1 000 mesures attendues)
for t in ["openaq_locations_raw", "openaq_measurements_raw", "openmeteo_weather_raw", "stations_cities_raw"]:
    print(t, spark.table(f"{CATALOG}.bronze.{t}").count())
