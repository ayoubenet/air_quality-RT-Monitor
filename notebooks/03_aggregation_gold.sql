-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Agrégation Gold (schéma en étoile)
-- MAGIC `fact_air_quality` + `dim_date`, `dim_station`, `dim_pollutant`, contraintes PK/FK,
-- MAGIC liquid clustering (date_key, station_key), vue `agg_daily_city_pollutant`, OPTIMIZE + ANALYZE.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'tp_decisionnel_dbx_projet_collab';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);
-- Rechargement complet : supprimer d'abord le fait (ses FK bloquent le remplacement des dimensions)
DROP TABLE IF EXISTS gold.fact_air_quality;

-- COMMAND ----------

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

-- COMMAND ----------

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

-- COMMAND ----------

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

-- COMMAND ----------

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

-- COMMAND ----------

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

-- COMMAND ----------

-- Optimisation
OPTIMIZE gold.fact_air_quality;
ANALYZE TABLE gold.fact_air_quality COMPUTE STATISTICS FOR ALL COLUMNS;

-- COMMAND ----------

-- Contrôles : volume du fait (≥ 1 000) et clés étrangères orphelines (doit renvoyer 0)
SELECT
  (SELECT count(*) FROM gold.fact_air_quality) AS nb_faits,
  (SELECT count(*) FROM gold.fact_air_quality f LEFT JOIN gold.dim_station s USING (station_key) WHERE s.station_key IS NULL) AS orphelins_station,
  (SELECT count(*) FROM gold.fact_air_quality f LEFT JOIN gold.dim_date d USING (date_key) WHERE d.date_key IS NULL) AS orphelins_date;
