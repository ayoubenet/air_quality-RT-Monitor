-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 · Vues SQL du dashboard AI/BI
-- MAGIC `v_kpi`, `v_hourly_profile`, `v_wind_effect` (en plus de `agg_daily_city_pollutant` créée en 03).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'tp_decisionnel_dbx_projet_collab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- KPI globaux
CREATE OR REPLACE VIEW gold.v_kpi AS
SELECT p.pollutant_code,
       round(avg(CASE WHEN NOT f.is_value_imputed THEN f.value END), 1) AS avg_value,
       round(100 * avg(CAST(f.exceeds_who AS INT)), 1) AS pct_hours_over_who,
       count(DISTINCT f.station_key) AS nb_stations, count(*) AS nb_mesures
FROM gold.fact_air_quality f JOIN gold.dim_pollutant p USING (pollutant_key)
GROUP BY p.pollutant_code;

-- COMMAND ----------

-- Profil horaire (heures de pointe)
CREATE OR REPLACE VIEW gold.v_hourly_profile AS
SELECT s.city, p.pollutant_code, f.hour, avg(f.value) AS avg_value
FROM gold.fact_air_quality f
JOIN gold.dim_station s USING (station_key) JOIN gold.dim_pollutant p USING (pollutant_key)
WHERE NOT f.is_value_imputed GROUP BY ALL;

-- COMMAND ----------

-- Météo vs pollution (par tranche de vent)
CREATE OR REPLACE VIEW gold.v_wind_effect AS
SELECT p.pollutant_code,
       CASE WHEN wind_speed_kmh < 5 THEN '0-5' WHEN wind_speed_kmh < 15 THEN '5-15'
            WHEN wind_speed_kmh < 30 THEN '15-30' ELSE '30+' END AS wind_band_kmh,
       avg(f.value) AS avg_value, count(*) AS nb
FROM gold.fact_air_quality f JOIN gold.dim_pollutant p USING (pollutant_key)
WHERE NOT f.is_value_imputed AND wind_speed_kmh IS NOT NULL GROUP BY ALL;
