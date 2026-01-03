# Databricks notebook source


# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    year,
    month,
    dayofmonth,
    hour
)

# COMMAND ----------

df_april_bronze = spark.read.format("csv")\
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_april_2014.csv")

# COMMAND ----------

df_april_bronze.display(10)

# COMMAND ----------

df_april_bronze.printSchema()

# COMMAND ----------

df_april = df_april_bronze.withColumnRenamed(
    "Date/Time",
    "datetime")\
    .withColumnRenamed(
        "Lat",
        "lat")\
    .withColumnRenamed(
        "Lon",
        "lon")\
    .withColumnRenamed(
        "Base",
        "base")

# COMMAND ----------

df_april.printSchema()

# COMMAND ----------

df_april = df_april.withColumn(
    "pickup_timestamp",
    to_timestamp(col("datetime"), "M/d/yyyy H:mm:ss")
)

# COMMAND ----------

df_april = df_april.drop("datetime")

# COMMAND ----------

df_april = df_april \
    .withColumn("year",year("pickup_timestamp"))\
    .withColumn("month",month("pickup_timestamp"))\
    .withColumn("day",dayofmonth("Pickup_timestamp"))\
    .withColumn("hour",hour("pickup_timestamp"))

# COMMAND ----------

df_april = df_april.filter(
    (col("lat").between(-90, 90)) &
    (col("lon").between(-180, 180))
)

# COMMAND ----------

df_april = df_april.dropna(
    subset = ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_april = df_april.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_april.printSchema()

# COMMAND ----------



# COMMAND ----------

df_april.write.format("delta")\
    .mode("overwrite") \
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups")
    

# COMMAND ----------

df_check = spark.read.format("delta")\
    .load("/Volumes/ubers_data/silver/silver_volume/uber_pickups/")

df_check.show(10,truncate=False)

# COMMAND ----------

df_check.count()

# COMMAND ----------

df_check.printSchema()

# COMMAND ----------

df_check.select("year","month","day").distinct().show()

# COMMAND ----------

df_check.filter(
    col("lat").isNull() |
    col("lon").isNull() |
    col("pickup_timestamp").isNull()    
).count()