# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC create catalog if not exists ubers_data;
# MAGIC use catalog ubers_data;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC create schema if not exists ubers_data.bronze;
# MAGIC create schema if not exists ubers_data.silver;
# MAGIC create schema if not exists ubers_data.gold;

# COMMAND ----------

