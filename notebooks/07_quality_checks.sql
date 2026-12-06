-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 07 · Contrôles qualité et preuves pour le rapport
-- MAGIC Comptages par couche, effet du dédoublonnage, valeurs imputées, clés orphelines, colonnes techniques.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'tp_decisionnel_dbx_projet_collab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- Volumes par couche
SELECT 'bronze.openaq_measurements_raw' AS table_name, count(*) AS nb FROM bronze.openaq_measurements_raw
UNION ALL SELECT 'bronze.openmeteo_weather_raw', count(*) FROM bronze.openmeteo_weather_raw
UNION ALL SELECT 'bronze.stations_cities_raw',   count(*) FROM bronze.stations_cities_raw
UNION ALL SELECT 'silver.measurements',          count(*) FROM silver.measurements
UNION ALL SELECT 'silver.weather_hourly',        count(*) FROM silver.weather_hourly
UNION ALL SELECT 'silver.stations',              count(*) FROM silver.stations
UNION ALL SELECT 'gold.fact_air_quality',        count(*) FROM gold.fact_air_quality;

-- COMMAND ----------

-- Dédoublonnage : lignes brutes vs clés distinctes
SELECT 'mesures (sensor_id, heure)' AS cle,
       (SELECT count(*) FROM bronze.openaq_measurements_raw) AS lignes_bronze,
       (SELECT count(*) FROM silver.measurements) AS lignes_silver
UNION ALL
SELECT 'stations (station_id)',
       (SELECT count(*) FROM bronze.stations_cities_raw),
       (SELECT count(*) FROM silver.stations);

-- COMMAND ----------

-- Défauts du CSV corrigés : dates invalides devenues NULL, populations non numériques, pays normalisés
SELECT count(*) AS nb_stations,
       count_if(commissioning_date IS NULL) AS dates_invalides_ou_vides,
       count_if(population IS NULL) AS populations_manquantes,
       count(DISTINCT country_code) AS nb_pays,
       collect_set(country_code) AS codes_pays
FROM silver.stations;

-- COMMAND ----------

-- Valeurs imputées (NULL ou négatives -> 0.0), exclues des moyennes
SELECT parameter_name, count(*) AS nb, count_if(is_value_imputed) AS nb_imputees,
       round(100 * avg(CAST(is_value_imputed AS INT)), 2) AS pct_imputees
FROM silver.measurements GROUP BY parameter_name ORDER BY parameter_name;

-- COMMAND ----------

-- Couverture météo de la jointure (mesures sans météo)
SELECT count(*) AS nb_mesures, count_if(temperature_c IS NULL) AS sans_meteo
FROM silver.air_quality_enriched;

-- COMMAND ----------

-- Intégrité référentielle du modèle en étoile (doit renvoyer 0 partout)
SELECT
  (SELECT count(*) FROM gold.fact_air_quality f LEFT JOIN gold.dim_date d USING (date_key) WHERE d.date_key IS NULL) AS orphelins_date,
  (SELECT count(*) FROM gold.fact_air_quality f LEFT JOIN gold.dim_station s USING (station_key) WHERE s.station_key IS NULL) AS orphelins_station,
  (SELECT count(*) FROM gold.fact_air_quality f LEFT JOIN gold.dim_pollutant p USING (pollutant_key) WHERE p.pollutant_key IS NULL) AS orphelins_polluant;

-- COMMAND ----------

-- Colonnes techniques Bronze (capture d'écran)
SELECT * FROM bronze.openaq_measurements_raw ORDER BY _ingestion_date DESC LIMIT 10;
