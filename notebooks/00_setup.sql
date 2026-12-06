-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Setup Unity Catalog
-- MAGIC Crée le catalogue, les schémas `bronze` / `silver` / `gold` et le volume `bronze.raw_landing`.
-- MAGIC À lancer une seule fois. Le nom du catalogue vient du widget `catalog`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'tp_decisionnel_dbx_projet_collab';

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS IDENTIFIER(:catalog);
USE CATALOG IDENTIFIER(:catalog);
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE VOLUME IF NOT EXISTS bronze.raw_landing;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC catalog = dbutils.widgets.get("catalog")
-- MAGIC for sub in ["stations_csv", "openaq_json", "openmeteo_json"]:
-- MAGIC     dbutils.fs.mkdirs(f"/Volumes/{catalog}/bronze/raw_landing/{sub}")
-- MAGIC display(dbutils.fs.ls(f"/Volumes/{catalog}/bronze/raw_landing"))
