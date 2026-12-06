# Plan de projet — Qualité de l'air sur Databricks

Dec 2, 2026 · @Layouweb

## 1. Contexte, objectifs et périmètre

Le projet transpose le projet « Real-Time Air Quality Forecasting & MLOps » en une plateforme décisionnelle 100 % Databricks : ingestion, transformation, orchestration, ML et dashboard tournent dans le même workspace, sans Airflow, Power BI ni Docker.

**Question métier.** Quelle est la qualité de l'air (PM2.5, PM10, NO2, O3) par ville et par station, comment évolue-t-elle dans le temps, et quel est le rôle de la météo (vent, température, pluie) ?

**Correspondance avec l'ancien projet**

| Ancien projet | Version Databricks |
| --- | --- |
| Scripts Python d'ingestion OpenAQ + Open-Meteo | Notebook `01_ingestion_bronze` (requests + pandas → Delta) |
| Stockage local / CSV | Unity Catalog : tables Delta bronze / silver / gold |
| GitHub Actions (réentraînement hebdo) | Databricks Workflows (planifié chaque jour à 00:00 UTC) |
| LSTM / XGBoost + MLflow | XGBoost + MLflow managé, modèle enregistré dans Unity Catalog (optionnel) |
| Evidently (dérive) | Lakehouse Monitoring sur la table Gold |
| FastAPI + Docker | Supprimés (non demandés ; prévisions écrites dans une table Gold) |
| Streamlit | Dashboard AI/BI (Lakeview) sur le SQL Warehouse |

**Exigences du cahier des charges couvertes** : 3 sources hétérogènes (2 API + 1 CSV avec défauts), 1 fait ≥ 1 000 lignes et 3 dimensions, 3 colonnes techniques en Bronze, transformations Silver imposées, étoile en Gold avec optimisation, workflow à 3 tâches avec alerte e-mail et planification quotidienne, restitution et captures d'écran.

Partout dans ce document, remplacez `XX` par votre numéro de groupe (ex. `03`).

## 2. Architecture et configuration Unity Catalog (Partie 1)

Tout vit dans un seul catalogue `tp_decisionnel_dbx``_``p``r``o``j``e``t``_``c``olla``b` avec trois schémas ; les fichiers bruts et les réponses JSON des API atterrissent d'abord dans le volume `bronze.raw_landing`.

```mermaid
flowchart LR
  A[OpenAQ API v3] --> B[(Bronze)]
  M[Open-Meteo API] --> B
  C[stations_cities.csv] --> B
  B --> S[(Silver)]
  S --> G[(Gold: étoile)]
  G --> D[Dashboard AI/BI]
  G --> ML[ML Forecast + MLflow]
```

Les deux API et le CSV entrent en Bronze ; Silver joint la météo aux mesures ; Gold sert le dashboard et le bonus ML. Le même job pilote les trois couches.

**Étapes**

1. Dans *Catalog Explorer* (ou un notebook SQL), créer le catalogue, les schémas et le volume avec le script ci-dessous.
2. Créer le dossier du projet dans le Workspace : `/Workspace/Users/<vous>/air_quality/` avec les notebooks `00_setup`, `01_ingestion_bronze`, `02_transformation_silver`, `03_aggregation_gold`, `04_ml_forecast` (optionnel).
3. Stocker la clé OpenAQ dans un secret scope (voir section 3), jamais en clair dans un notebook.
4. *SQL Warehouses* → *Create* : nom `wh_air_quality`, taille 2X-Small, serverless si disponible, arrêt auto après 10 min. Le démarrer.
5. Compute des notebooks : serverless (recommandé) ou un petit cluster single-node.

```sql
-- 00_setup (notebook SQL)
CREATE CATALOG IF NOT EXISTS tp_decisionnel_dbx_groupe_XX;
USE CATALOG tp_decisionnel_dbx_groupe_XX;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE VOLUME IF NOT EXISTS bronze.raw_landing;
-- Sous-dossiers du volume (depuis Python) :
-- dbutils.fs.mkdirs('/Volumes/tp_decisionnel_dbx_groupe_XX/bronze/raw_landing/stations_csv')
-- dbutils.fs.mkdirs('/Volumes/tp_decisionnel_dbx_groupe_XX/bronze/raw_landing/openaq_json')
-- dbutils.fs.mkdirs('/Volumes/tp_decisionnel_dbx_groupe_XX/bronze/raw_landing/openmeteo_json')
```

Si l'édition gratuite (Free Edition) ne permet pas de créer un catalogue, créer les schémas `bronze`, `silver`, `gold` dans le catalogue disponible et le signaler dans le rapport.

## 3. Sources de données

Trois sources de formats différents (JSON paginé avec clé, JSON ouvert, CSV sale) prouvent que le pipeline gère l'hétérogénéité.

| Rôle | Source | Format / accès | Contenu utilisé | Volume visé |
| --- | --- | --- | --- | --- |
| Principale (fait) | [OpenAQ API v3](https://docs.openaq.org/api) | JSON, **clé API obligatoire** | Mesures horaires par capteur : PM2.5, PM10, NO2, O3 | 30 à 40 capteurs × 30 jours × 24 h ≈ 20 000 à 28 000 lignes |
| Complémentaire | [Open-Meteo](https://open-meteo.com/en/docs) | JSON, sans clé (usage non commercial) | Météo horaire : température, humidité, vent, précipitations | 1 série par ville, même période |
| Référentiel avec défauts | `stations_cities.csv` (fait main) | CSV déposé dans `raw_landing` | Station, ville, pays, région, population, date de mise en service | 40 à 60 lignes, dont doublons et erreurs |

**OpenAQ v3 exige une clé API.** Inscription gratuite sur [explore.openaq.org/register](https://explore.openaq.org/register), puis envoi de la clé dans l'en-tête `X-API-Key` de chaque requête ([doc clé API](https://docs.openaq.org/using-the-api/api-key)). Sans clé, la requête est refusée. Limites gratuites : 60 requêtes/minute et 2 000/heure ; au-delà, HTTP 429 ([doc limites](https://docs.openaq.org/using-the-api/rate-limits)). Prévoir un `time.sleep(1.1)` entre appels.

Stocker la clé dans un secret scope (CLI Databricks ou terminal web du workspace) :

```bash
databricks secrets create-scope air_quality
databricks secrets put-secret air_quality openaq_api_key
```

Puis dans le notebook : `dbutils.secrets.get("air_quality", "openaq_api_key")`. Si les secret scopes ne sont pas disponibles, utiliser un paramètre de tâche (widget) et le mentionner dans le rapport.

**Endpoints OpenAQ utilisés**

- `GET /v3/locations?coordinates=<lat>,<lon>&radius=25000&limit=100` : stations autour de chaque ville, avec leurs capteurs (`sensors[].id`, `sensors[].parameter.name`).
- `GET /v3/sensors/{sensor_id}/measurements/hourly?datetime_from=...&datetime_to=...&limit=1000&page=N` : valeurs horaires d'un capteur.
- `GET /v3/parameters` : libellés et unités des polluants (alimente DimPollutant).

**Choix des villes.** La couverture OpenAQ en Tunisie est faible : vérifier d'abord `iso=TN`. Si moins de 1 000 mesures sont disponibles, prendre 6 à 8 villes bien couvertes (ex. Paris, Lyon, Marseille, Madrid, Barcelone, Berlin, Milan) et garder Tunis si elle a des capteurs actifs.

**Open-Meteo.** `https://api.open-meteo.com/v1/forecast?latitude=..&longitude=..&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation&past_days=31&forecast_days=1&timezone=UTC` pour les exécutions quotidiennes ; `https://archive-api.open-meteo.com/v1/archive` (avec `start_date`/`end_date`) pour un historique plus long.

**Défauts à injecter volontairement dans le CSV** (et à documenter dans le rapport) :

- Doublons exacts et doublons de clé (`station_id` répété avec une ligne différente).
- Casse et espaces incohérents : `paris`, `PARIS`, `Paris`.
- Dates invalides ou hétérogènes : `2021-13-45`, `31/02/2022`, `2020/05/10`, vide.
- Numériques mal formés : latitude `48,8566` (virgule), population `2 148 000` ou `N/A`.
- Pays manquant ou sous deux formes (`FR` et `France`).

Exemple de lignes :

```csv
station_id,station_name,city,country,region,latitude,longitude,population,commissioning_date
2178,Paris Centre,Paris,FR,Ile-de-France,48.8566,2.3522,2148000,2019-03-01
2178,Paris Centre, PARIS ,France,Ile-de-France,"48,8566",2.3522,2 148 000,01/03/2019
3051,Lyon Gerland,lyon,FR,Auvergne-Rhone-Alpes,45.7578,4.8320,N/A,2021-13-45
```

Les `station_id` du CSV doivent correspondre aux `locations.id` renvoyés par OpenAQ : générer d'abord la liste des stations, puis l'exporter et la « salir » à la main.

## 4. Ingestion Bronze (Partie 2)

Le notebook `01_ingestion_bronze` appelle les deux API avec `requests`, sauvegarde chaque réponse JSON brute dans `raw_landing`, lit le CSV avec `spark.read`, puis écrit 4 tables Delta en mode append, toutes avec les 3 colonnes techniques.

**Étapes**

1. Uploader `stations_cities.csv` dans `/Volumes/tp_decisionnel_dbx_groupe_XX/bronze/raw_landing/stations_csv/` (Catalog Explorer → volume → *Upload*).
2. Créer les widgets `batch_id` (rempli par le Workflow avec `{{job.run_id}}`), `days_back` (30 au premier lancement, 2 ensuite).
3. Appeler `/v3/locations` pour chaque ville, garder les capteurs pm25, pm10, no2, o3.
4. Pour chaque capteur, paginer `/measurements/hourly` jusqu'à une page vide.
5. Appeler Open-Meteo pour chaque ville.
6. Ajouter `_ingestion_date`, `_source_api` ou `_source_file`, `_batch_id` et écrire en Delta.
7. Contrôle : `SELECT COUNT(*)` par table, vérifier ≥ 1 000 lignes de mesures.

**Tables Bronze** (types bruts : tout en STRING sauf les colonnes techniques, pour ne rien perdre)

| Table | Colonnes métier | Grain |
| --- | --- | --- |
| `bronze.openaq_locations_raw` | location\_id, location\_name, locality, country\_code, latitude, longitude, sensor\_id, parameter\_name, parameter\_units, city\_query | 1 ligne par capteur |
| `bronze.openaq_measurements_raw` | sensor\_id, location\_id, parameter\_name, units, value, datetime\_from\_utc, datetime\_to\_utc, raw\_json | 1 ligne par capteur et par heure |
| `bronze.openmeteo_weather_raw` | city, latitude, longitude, time, temperature\_2m, relative\_humidity\_2m, wind\_speed\_10m, precipitation | 1 ligne par ville et par heure |
| `bronze.stations_cities_raw` | station\_id, station\_name, city, country, region, latitude, longitude, population, commissioning\_date | 1 ligne par ligne du CSV (doublons inclus) |

Colonnes techniques ajoutées partout : `_ingestion_date TIMESTAMP`, `_source_api STRING` (URL de l'endpoint) ou `_source_file STRING` (chemin du fichier), `_batch_id STRING`.

**Squelette de code**

```python
# 01_ingestion_bronze
import requests, time, json, pandas as pd
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F

CATALOG = "tp_decisionnel_dbx_groupe_XX"
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"
dbutils.widgets.text("batch_id", "manual")
dbutils.widgets.text("days_back", "30")
BATCH_ID = dbutils.widgets.get("batch_id")
DAYS_BACK = int(dbutils.widgets.get("days_back"))
API_KEY = dbutils.secrets.get("air_quality", "openaq_api_key")
HEADERS = {"X-API-Key": API_KEY}
BASE = "https://api.openaq.org/v3"
POLLUTANTS = {"pm25", "pm10", "no2", "o3"}
CITIES = {"Paris": (48.8566, 2.3522), "Lyon": (45.7640, 4.8357),
          "Madrid": (40.4168, -3.7038), "Berlin": (52.5200, 13.4050)}  # à compléter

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

# 4) CSV stations (lu tel quel, tout en STRING)
CSV_PATH = f"{LANDING}/stations_csv/stations_cities.csv"
stations = spark.read.option("header", True).option("inferSchema", False).csv(CSV_PATH)
add_tech_cols(stations, "_source_file", CSV_PATH) \
    .write.mode("overwrite").saveAsTable(f"{CATALOG}.bronze.stations_cities_raw")
```

Le CSV est en `overwrite` (référentiel complet à chaque fois), les API en `append` (historique conservé, les doublons de recouvrement sont traités en Silver).

## 5. Transformation Silver (Partie 3)

Le notebook `02_transformation_silver` type, nettoie et dédoublonne chaque source, puis joint la météo à chaque mesure sur (ville, heure UTC) pour produire `silver.air_quality_enriched`.

**Transformations imposées, adaptées au sujet**

| Exigence du cahier des charges | Application ici |
| --- | --- |
| Conversion DateKey STRING → DATE | `datetime_from_utc` (STRING ISO) → `measured_at TIMESTAMP` puis `date_key DATE` (YYYY-MM-DD) ; dans le CSV, `commissioning_date` multi-formats → DATE, NULL si invalide |
| Dédoublonnage sur clés primaires | Mesures : (sensor\_id, measured\_at) ; météo : (city, observed\_at) ; stations : station\_id, en gardant la ligne la plus complète |
| Nulls → 0.0 sur les montants | `precipitation_mm` NULL → 0.0 ; `value` NULL ou négative → 0.0 avec `is_value_imputed = true`, ces lignes étant exclues des moyennes en Gold |
| Enrichissement par la source complémentaire | Jointure gauche des mesures avec la météo horaire Open-Meteo sur `city` + `measured_at` |

Nettoyages supplémentaires du CSV : `trim` + `initcap` sur la ville, pays normalisé en code ISO-2 (`France` → `FR`), latitude avec virgule → point, population sans espaces et `N/A` → NULL.

**Tables Silver**

| Table | Colonnes (type) | Clé |
| --- | --- | --- |
| `silver.stations` | station\_id INT, station\_name STRING, city STRING, country\_code STRING, region STRING, latitude DOUBLE, longitude DOUBLE, population BIGINT, commissioning\_date DATE | station\_id |
| `silver.sensors` | sensor\_id INT, station\_id INT, parameter\_name STRING, units STRING | sensor\_id |
| `silver.measurements` | sensor\_id INT, station\_id INT, parameter\_name STRING, units STRING, value DOUBLE, is\_value\_imputed BOOLEAN, measured\_at TIMESTAMP, date\_key DATE, hour INT | (sensor\_id, measured\_at) |
| `silver.weather_hourly` | city STRING, observed\_at TIMESTAMP, temperature\_c DOUBLE, humidity\_pct DOUBLE, wind\_speed\_kmh DOUBLE, precipitation\_mm DOUBLE | (city, observed\_at) |
| `silver.air_quality_enriched` | mesures + city, country\_code + colonnes météo | (sensor\_id, measured\_at) |

Chaque table Silver garde `_batch_id` et ajoute `_processed_at`.

**Squelette de code**

```python
# 02_transformation_silver
from pyspark.sql import functions as F, Window as W
CATALOG = "tp_decisionnel_dbx_groupe_XX"
b, s = f"{CATALOG}.bronze", f"{CATALOG}.silver"

# --- Stations (CSV sale) ---
raw = spark.table(f"{b}.stations_cities_raw")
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

# --- Capteurs ---
spark.table(f"{b}.openaq_locations_raw").select(
    F.col("sensor_id").cast("int"), F.col("location_id").cast("int").alias("station_id"),
    "parameter_name", F.col("parameter_units").alias("units")).dropDuplicates(["sensor_id"]) \
  .write.mode("overwrite").saveAsTable(f"{s}.sensors")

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

# --- Enrichissement (jointure API complémentaire) ---
stations = spark.table(f"{s}.stations").select("station_id", "city", "country_code")
enriched = (m.join(stations, "station_id", "left")
  .join(wx.withColumnRenamed("city", "wx_city"),
        (F.col("city") == F.col("wx_city")) & (F.col("measured_at") == F.col("observed_at")), "left")
  .drop("wx_city", "observed_at"))
enriched.write.mode("overwrite").saveAsTable(f"{s}.air_quality_enriched")
```

`try_to_date` existe dans les runtimes récents (DBR 15+ / serverless) ; sinon, utiliser `spark.sql.ansi.enabled=false` avec `to_date`. Noter dans le rapport le nombre de lignes avant et après dédoublonnage pour chaque table : c'est la preuve du traitement qualité.

## 6. Modélisation Gold et optimisation (Partie 4)

Le Gold est un schéma en étoile au grain « une mesure horaire d'un polluant dans une station » : `gold.fact_air_quality` au centre, entourée de `dim_date`, `dim_station` (qui porte la ville) et `dim_pollutant`. Les relations sont déclarées avec des contraintes PRIMARY KEY / FOREIGN KEY de Unity Catalog, ce qui affiche le modèle dans Catalog Explorer.

**Tables Gold**

| Table | Colonnes | Clés |
| --- | --- | --- |
| `gold.dim_date` | date\_key DATE, year INT, quarter INT, month INT, month\_name STRING, day INT, day\_of\_week INT, day\_name STRING, is\_weekend BOOLEAN, season STRING | PK date\_key |
| `gold.dim_station` | station\_key INT, station\_id INT, station\_name STRING, city STRING, country\_code STRING, region STRING, latitude DOUBLE, longitude DOUBLE, population BIGINT, commissioning\_date DATE | PK station\_key |
| `gold.dim_pollutant` | pollutant\_key INT, pollutant\_code STRING, pollutant\_name STRING, units STRING, who\_daily\_limit DOUBLE | PK pollutant\_key |
| `gold.fact_air_quality` | date\_key DATE, hour INT, station\_key INT, pollutant\_key INT, value DOUBLE, is\_value\_imputed BOOLEAN, temperature\_c DOUBLE, humidity\_pct DOUBLE, wind\_speed\_kmh DOUBLE, precipitation\_mm DOUBLE, exceeds\_who BOOLEAN | FK vers les 3 dimensions |
| `gold.agg_daily_city_pollutant` (vue d'agrégat) | date\_key, city, pollutant\_code, avg\_value, max\_value, nb\_hours, nb\_hours\_over\_who | pour le dashboard |

Seuils OMS 2021 sur 24 h utilisés dans `dim_pollutant` : PM2.5 15 µg/m³, PM10 45 µg/m³, NO2 25 µg/m³ ; O3 100 µg/m³ (valeur sur 8 h, appliquée à l'heure par simplification, à signaler).

**Squelette de code (notebook SQL `03_aggregation_gold`)**

```sql
USE CATALOG tp_decisionnel_dbx_groupe_XX;
-- Rechargement complet : supprimer d'abord le fait (ses FK bloquent le remplacement des dimensions)
DROP TABLE IF EXISTS gold.fact_air_quality;

-- DimDate : calendrier complet couvrant la période des mesures
CREATE OR REPLACE TABLE gold.dim_date (
  date_key DATE NOT NULL, year INT, quarter INT, month INT, month_name STRING,
  day INT, day_of_week INT, day_name STRING, is_weekend BOOLEAN, season STRING,
  CONSTRAINT pk_dim_date PRIMARY KEY (date_key));
INSERT INTO gold.dim_date
SELECT d, year(d), quarter(d), month(d), date_format(d, 'MMMM'), day(d), dayofweek(d),
       date_format(d, 'EEEE'), dayofweek(d) IN (1, 7),
       CASE WHEN month(d) IN (12,1,2) THEN 'Hiver' WHEN month(d) IN (3,4,5) THEN 'Printemps'
            WHEN month(d) IN (6,7,8) THEN 'Été' ELSE 'Automne' END
FROM (SELECT explode(sequence(min(date_key), max(date_key), INTERVAL 1 DAY)) AS d
      FROM silver.measurements);

-- DimStation (ville incluse, dénormalisée)
CREATE OR REPLACE TABLE gold.dim_station (
  station_key INT NOT NULL, station_id INT, station_name STRING, city STRING,
  country_code STRING, region STRING, latitude DOUBLE, longitude DOUBLE,
  population BIGINT, commissioning_date DATE,
  CONSTRAINT pk_dim_station PRIMARY KEY (station_key));
INSERT INTO gold.dim_station
SELECT row_number() OVER (ORDER BY station_id), station_id, station_name, city, country_code,
       region, latitude, longitude, population, commissioning_date
FROM silver.stations;

-- DimPollutant
CREATE OR REPLACE TABLE gold.dim_pollutant (
  pollutant_key INT NOT NULL, pollutant_code STRING, pollutant_name STRING,
  units STRING, who_daily_limit DOUBLE,
  CONSTRAINT pk_dim_pollutant PRIMARY KEY (pollutant_key));
INSERT INTO gold.dim_pollutant VALUES
  (1, 'pm25', 'Particules fines PM2.5', 'µg/m³', 15.0),
  (2, 'pm10', 'Particules PM10', 'µg/m³', 45.0),
  (3, 'no2',  'Dioxyde d''azote', 'µg/m³', 25.0),
  (4, 'o3',   'Ozone', 'µg/m³', 100.0);

-- Fait central
CREATE OR REPLACE TABLE gold.fact_air_quality (
  date_key DATE NOT NULL, hour INT, station_key INT NOT NULL, pollutant_key INT NOT NULL,
  value DOUBLE, is_value_imputed BOOLEAN, temperature_c DOUBLE, humidity_pct DOUBLE,
  wind_speed_kmh DOUBLE, precipitation_mm DOUBLE, exceeds_who BOOLEAN,
  CONSTRAINT fk_fact_date FOREIGN KEY (date_key) REFERENCES gold.dim_date,
  CONSTRAINT fk_fact_station FOREIGN KEY (station_key) REFERENCES gold.dim_station,
  CONSTRAINT fk_fact_pollutant FOREIGN KEY (pollutant_key) REFERENCES gold.dim_pollutant)
CLUSTER BY (date_key, station_key);
INSERT INTO gold.fact_air_quality
SELECT e.date_key, e.hour, s.station_key, p.pollutant_key, e.value, e.is_value_imputed,
       e.temperature_c, e.humidity_pct, e.wind_speed_kmh, e.precipitation_mm,
       NOT e.is_value_imputed AND e.value > p.who_daily_limit
FROM silver.air_quality_enriched e
JOIN gold.dim_station s ON e.station_id = s.station_id
JOIN gold.dim_pollutant p ON e.parameter_name = p.pollutant_code;

-- Agrégat pour le dashboard (imputations exclues des moyennes)
CREATE OR REPLACE VIEW gold.agg_daily_city_pollutant AS
SELECT f.date_key, s.city, p.pollutant_code,
       avg(CASE WHEN NOT f.is_value_imputed THEN f.value END) AS avg_value,
       max(f.value) AS max_value, count(*) AS nb_hours,
       sum(CAST(f.exceeds_who AS INT)) AS nb_hours_over_who
FROM gold.fact_air_quality f
JOIN gold.dim_station s USING (station_key)
JOIN gold.dim_pollutant p USING (pollutant_key)
GROUP BY ALL;

-- Optimisation
OPTIMIZE gold.fact_air_quality;
ANALYZE TABLE gold.fact_air_quality COMPUTE STATISTICS FOR ALL COLUMNS;
```

**Optimisation à justifier dans le rapport** : liquid clustering sur (date\_key, station\_key), car les filtres du dashboard portent sur la période et la station ; `OPTIMIZE` compacte les petits fichiers dus aux exécutions quotidiennes ; `ANALYZE` alimente l'optimiseur. Sur un runtime sans liquid clustering, remplacer par `OPTIMIZE gold.fact_air_quality ZORDER BY (date_key, station_key)` et retirer `CLUSTER BY`. Comparer le temps d'une requête filtrée avant et après (onglet *Query history* du SQL Warehouse) pour une capture.

**Contrôles** : `SELECT COUNT(*) FROM gold.fact_air_quality` (≥ 1 000), aucune clé étrangère orpheline (`LEFT JOIN ... WHERE dim.key IS NULL` doit renvoyer 0).

## 7. Orchestration avec Databricks Workflows (Partie 5)

Un job Lakeflow / Databricks Workflows nommé `Workflow_AirQuality_ETL_Groupe_XX` enchaîne les trois notebooks, envoie un e-mail si une tâche échoue et tourne chaque jour à 00:00 UTC.

**Étapes dans l'interface** (*Workflows* / *Jobs & Pipelines* → *Create job*)

1. Nommer le job `Workflow_AirQuality_ETL_Groupe_XX`.
2. Tâche `Ingestion_Bronze` : type *Notebook*, chemin `01_ingestion_bronze`, compute serverless, paramètres `batch_id = {{job.run_id}}` et `days_back = 2`.
3. Tâche `Transformation_Silver` : notebook `02_transformation_silver`, *Depends on* `Ingestion_Bronze`.
4. Tâche `Aggregation_Gold` : notebook `03_aggregation_gold` (ou tâche *SQL* sur le warehouse), *Depends on* `Transformation_Silver`.
5. Optionnel : tâche `ML_Forecast` (notebook `04_ml_forecast`) dépendant de `Aggregation_Gold`, avec *Run if* = *All succeeded*.
6. *Job notifications* → *Add* → *On failure* → votre adresse e-mail. Ajouter *On success* le temps d'une capture si vous voulez montrer un e-mail reçu.
7. *Schedules & Triggers* → *Scheduled* → *Advanced* → cron Quartz `0 0 0 * * ?`, fuseau **UTC**.
8. *Retries* : 1 tentative après 5 min sur `Ingestion_Bronze` (les API peuvent échouer ponctuellement).
9. *Run now* une première fois avec `days_back = 30` pour charger l'historique, puis laisser 2.
10. Tester l'alerte : forcer un échec (ex. mauvais nom de secret), lancer, capturer l'e-mail reçu, puis corriger.

**Équivalent YAML** (Databricks Asset Bundle, à joindre en annexe si le job est créé par l'interface : *View as code*)

```yaml
resources:
  jobs:
    workflow_airquality_etl:
      name: Workflow_AirQuality_ETL_Groupe_XX
      schedule:
        quartz_cron_expression: "0 0 0 * * ?"
        timezone_id: UTC
        pause_status: UNPAUSED
      email_notifications:
        on_failure: ["votre.adresse@exemple.com"]
      tasks:
        - task_key: Ingestion_Bronze
          notebook_task:
            notebook_path: ./notebooks/01_ingestion_bronze
            base_parameters: {batch_id: "{{job.run_id}}", days_back: "2"}
          max_retries: 1
          min_retry_interval_millis: 300000
        - task_key: Transformation_Silver
          depends_on: [{task_key: Ingestion_Bronze}]
          notebook_task: {notebook_path: ./notebooks/02_transformation_silver}
        - task_key: Aggregation_Gold
          depends_on: [{task_key: Transformation_Silver}]
          notebook_task: {notebook_path: ./notebooks/03_aggregation_gold}
        - task_key: ML_Forecast   # optionnel
          depends_on: [{task_key: Aggregation_Gold}]
          notebook_task: {notebook_path: ./notebooks/04_ml_forecast}
```

Pas de bloc `job_clusters` : les tâches notebook sans cluster tournent en serverless si le workspace l'active. Sinon, définir un petit job cluster single-node.

## 8. Bonus : prévision MLflow et surveillance de dérive

Ces deux briques ne sont pas exigées par le cahier des charges ; elles reprennent la partie MLOps de l'ancien projet et sont à faire seulement une fois les parties 1 à 6 validées.

**Prévision PM2.5 avec XGBoost + MLflow (notebook `04_ml_forecast`)**

1. Construire les features depuis `gold.fact_air_quality` (PM2.5 uniquement) : heure, jour de semaine, retards de 1, 3, 24 h, moyenne glissante 24 h, météo de l'heure.
2. Découpage temporel : 80 % les plus anciens pour l'entraînement, 20 % les plus récents pour le test (jamais aléatoire sur une série temporelle).
3. Entraîner avec `mlflow.xgboost.autolog()`, journaliser MAE et RMSE, comparer à un modèle naïf (valeur d'il y a 24 h).
4. Enregistrer le modèle dans Unity Catalog et lui donner l'alias `champion`.
5. Scorer la dernière heure connue de chaque station et écrire `gold.forecast_pm25` (station\_key, forecast\_for TIMESTAMP, predicted\_value, model\_version).

```python
# 04_ml_forecast (extrait)
import mlflow, xgboost as xgb
from pyspark.sql import functions as F, Window as W
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
CATALOG = "tp_decisionnel_dbx_groupe_XX"
mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Users/<vous>/air_quality_forecast")

w = W.partitionBy("station_key").orderBy("ts")
df = (spark.table(f"{CATALOG}.gold.fact_air_quality").filter("pollutant_key = 1 AND NOT is_value_imputed")
  .withColumn("ts", F.make_timestamp(F.year("date_key"), F.month("date_key"), F.day("date_key"), "hour", F.lit(0), F.lit(0)))
  .withColumn("lag_1", F.lag("value", 1).over(w)).withColumn("lag_3", F.lag("value", 3).over(w))
  .withColumn("lag_24", F.lag("value", 24).over(w))
  .withColumn("roll_24", F.avg("value").over(w.rowsBetween(-24, -1)))
  .withColumn("dow", F.dayofweek("date_key")).dropna()).toPandas().sort_values("ts")
FEATS = ["hour", "dow", "lag_1", "lag_3", "lag_24", "roll_24",
         "temperature_c", "humidity_pct", "wind_speed_kmh", "precipitation_mm"]
cut = int(len(df) * 0.8); train, test = df.iloc[:cut], df.iloc[cut:]

mlflow.xgboost.autolog(log_models=False)
with mlflow.start_run(run_name="xgb_pm25"):
    model = xgb.XGBRegressor(n_estimators=300, max_depth=6, learning_rate=0.05)
    model.fit(train[FEATS], train["value"])
    pred = model.predict(test[FEATS])
    mlflow.log_metric("mae", mean_absolute_error(test["value"], pred))
    mlflow.log_metric("rmse", root_mean_squared_error(test["value"], pred))
    mlflow.log_metric("mae_naive_24h", mean_absolute_error(test["value"], test["lag_24"]))
    mlflow.xgboost.log_model(model, "model", input_example=train[FEATS].head(5),
        registered_model_name=f"{CATALOG}.gold.pm25_forecaster")
```

Puis : `MlflowClient().set_registered_model_alias(f"{CATALOG}.gold.pm25_forecaster", "champion", <version>)`. Capture : la page de l'expérience (runs + métriques) et le modèle dans Catalog Explorer.

**Surveillance de dérive avec Lakehouse Monitoring (remplace Evidently)**

1. Catalog Explorer → `silver.air_quality_enriched` → onglet *Quality* → *Get started* / *Create monitor*.
2. Profil *Time series*, colonne de temps `measured_at`, granularité 1 jour, schéma de sortie `gold`.
3. Planification quotidienne (ou rafraîchissement en fin de workflow).
4. Databricks crée deux tables de métriques (`..._profile_metrics`, `..._drift_metrics`) et un dashboard automatique : capturer la dérive de `value` et `temperature_c` d'un jour sur l'autre, ainsi que le taux de nulls.

Version code, si l'interface n'est pas disponible :

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorTimeSeries
w = WorkspaceClient()
w.quality_monitors.create(
    table_name=f"{CATALOG}.silver.air_quality_enriched",
    assets_dir="/Workspace/Users/<vous>/monitoring",
    output_schema_name=f"{CATALOG}.gold",
    time_series=MonitorTimeSeries(timestamp_col="measured_at", granularities=["1 day"]))
```

Le nom et l'API de cette fonctionnalité évoluent (« Lakehouse Monitoring », « Data quality monitoring ») : suivre l'intitulé affiché dans votre workspace. Elle peut être absente de la Free Edition ; dans ce cas, le dire dans le rapport et calculer à la main un indicateur de dérive (moyenne et écart-type de PM2.5 de la semaine courante contre la précédente) dans une vue Gold.

## 9. Restitution : dashboard AI/BI (Partie 6)

La restitution se fait dans un dashboard AI/BI (Lakeview) branché sur `wh_air_quality_groupe_XX`, construit sur des vues SQL Gold, ce qui correspond à l'option « Databricks SQL Dashboards : vues SQL + visualisations » du cahier des charges.

**Vues SQL à créer** (dans `gold`)

```sql
-- KPI globaux
CREATE OR REPLACE VIEW gold.v_kpi AS
SELECT p.pollutant_code,
       round(avg(CASE WHEN NOT f.is_value_imputed THEN f.value END), 1) AS avg_value,
       round(100 * avg(CAST(f.exceeds_who AS INT)), 1) AS pct_hours_over_who,
       count(DISTINCT f.station_key) AS nb_stations, count(*) AS nb_mesures
FROM gold.fact_air_quality f JOIN gold.dim_pollutant p USING (pollutant_key)
GROUP BY p.pollutant_code;

-- Profil horaire (heures de pointe)
CREATE OR REPLACE VIEW gold.v_hourly_profile AS
SELECT s.city, p.pollutant_code, f.hour, avg(f.value) AS avg_value
FROM gold.fact_air_quality f
JOIN gold.dim_station s USING (station_key) JOIN gold.dim_pollutant p USING (pollutant_key)
WHERE NOT f.is_value_imputed GROUP BY ALL;

-- Météo vs pollution (par tranche de vent)
CREATE OR REPLACE VIEW gold.v_wind_effect AS
SELECT p.pollutant_code,
       CASE WHEN wind_speed_kmh < 5 THEN '0-5' WHEN wind_speed_kmh < 15 THEN '5-15'
            WHEN wind_speed_kmh < 30 THEN '15-30' ELSE '30+' END AS wind_band_kmh,
       avg(f.value) AS avg_value, count(*) AS nb
FROM gold.fact_air_quality f JOIN gold.dim_pollutant p USING (pollutant_key)
WHERE NOT f.is_value_imputed AND wind_speed_kmh IS NOT NULL GROUP BY ALL;
```

**Contenu du dashboard** (*Dashboards* → *Create dashboard* → onglet *Data* : ajouter les vues ; onglet *Canvas* : les visuels)

| Visuel | Type | Source |
| --- | --- | --- |
| Moyenne PM2.5, % d'heures au-dessus du seuil OMS, nb de stations, nb de mesures | Compteurs (KPI) | `v_kpi` |
| Évolution journalière par ville | Courbes, une par ville | `agg_daily_city_pollutant` |
| Classement des villes par moyenne | Barres horizontales | `agg_daily_city_pollutant` |
| Profil horaire (pics du matin et du soir) | Courbe ou heatmap heure × ville | `v_hourly_profile` |
| Effet du vent sur la concentration | Barres par tranche de vent | `v_wind_effect` |
| Carte des stations | Carte de points (lat/lon) colorée par moyenne | `dim_station` + fait |
| Prévision PM2.5 (si bonus fait) | Courbe réel vs prévu | `forecast_pm25` |

Filtres globaux : période (`date_key`), ville, polluant. Publier le dashboard, puis ajouter un *Schedule* de rafraîchissement quotidien à 01:00 UTC (après le workflow). Option rapide : un espace Genie sur les tables Gold pour poser des questions en langage naturel, à montrer en démo.

## 10. Livrables : captures, planning et rapport

### Captures d'écran à prendre

Les quatre premières sont exigées explicitement par le cahier des charges ; les autres servent de preuves dans le rapport.

| # | Capture | Où la prendre | Exigée |
| --- | --- | --- | --- |
| 1 | Arborescence Unity Catalog : catalogue, 3 schémas, volume, toutes les tables | Catalog Explorer, schémas dépliés | Oui |
| 2 | Graphe d'exécution du Workflow (3 tâches vertes) | Job → *Runs* → un run réussi → vue graphe | Oui |
| 3 | Modèle en étoile (relations PK/FK) | Catalog Explorer → `fact_air_quality` → *View relationships* / diagramme ER | Oui |
| 4 | Dashboard publié avec filtres | AI/BI Dashboard, vue publiée | Oui |
| 5 | Configuration du job : planification 00:00 UTC et notification d'échec | Job → panneau de droite | Recommandé |
| 6 | E-mail d'alerte reçu après un échec provoqué | Boîte mail | Recommandé |
| 7 | Fichiers dans le volume `raw_landing` | Catalog Explorer → volume | Recommandé |
| 8 | Aperçu Bronze avec les 3 colonnes techniques | `SELECT * ... LIMIT 10` | Recommandé |
| 9 | Avant/après qualité : lignes CSV brutes vs `silver.stations`, comptages avant/après dédoublonnage | Notebook Silver | Recommandé |
| 10 | `COUNT(*)` du fait ≥ 1 000 | SQL Editor | Recommandé |
| 11 | SQL Warehouse démarré | *SQL Warehouses* | Recommandé |
| 12 | Expérience MLflow et monitor de dérive | *Experiments*, onglet *Quality* | Bonus |

### Planning sur 5 semaines

La date de rendu n'est pas indiquée dans le cahier des charges : le planning est en semaines relatives, à caler sur la date réelle.

| Semaine | Travail | Critère de fin |
| --- | --- | --- |
| S1 | Clé OpenAQ, choix des villes, création du catalogue/schémas/volume/warehouse, CSV sale | Arborescence UC complète, capture 1 |
| S2 | Notebook Bronze (3 sources, colonnes techniques) | ≥ 1 000 mesures en Bronze |
| S3 | Notebook Silver + notebook Gold (étoile, contraintes, optimisation) | Fait et 3 dimensions chargés, capture 3 |
| S4 | Workflow (3 tâches, alerte, planification), dashboard AI/BI | Run planifié réussi, e-mail testé, captures 2, 4, 5, 6 |
| S5 | Bonus ML et monitoring si le temps le permet, rédaction du rapport, répétition de la démo | Rapport final |

Laisser le workflow tourner plusieurs nuits avant le rendu : l'historique des runs quotidiens est une preuve forte de l'automatisation.

### Plan du rapport de synthèse

1. Introduction : contexte (qualité de l'air), question métier, objectifs.
2. Architecture : schéma médaillon, choix des outils (tout Databricks) et justification.
3. Configuration Unity Catalog : catalogue, schémas, volume, warehouse, gestion de la clé API.
4. Sources de données : description des 3 sources, hétérogénéité, défauts de qualité injectés.
5. Ingestion Bronze : méthode, colonnes techniques, volumes ingérés.
6. Transformation Silver : chaque règle imposée et son application, tableau avant/après, choix sur les nulls de `value`.
7. Modélisation Gold : schéma en étoile, grain du fait, dictionnaire des tables, optimisation et mesure du gain.
8. Orchestration : DAG, planification, alerte, historique des runs.
9. Restitution : dashboard, indicateurs, principaux enseignements (villes les plus polluées, heures de pointe, effet du vent).
10. Bonus MLOps : modèle, métriques vs naïf, surveillance de dérive.
11. Limites et perspectives : couverture OpenAQ, limites d'API, seuil O3 simplifié, passage en streaming (Auto Loader) ou en pipelines déclaratifs.
12. Conclusion. Annexes : code des notebooks, YAML du job, captures.

### Sources

- [OpenAQ, clé API](https://docs.openaq.org/using-the-api/api-key) et [limites de débit](https://docs.openaq.org/using-the-api/rate-limits)
- [OpenAQ, référence API v3](https://docs.openaq.org/api)
- [Open-Meteo, documentation](https://open-meteo.com/en/docs)
- Cahier des charges : « Projet Collaboratif en Informatique Décisionnelle : Data Intelligence Platform », ENET'Com, 3ID, 2026-2027
