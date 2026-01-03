# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

from pyspark.sql.functions import col,to_timestamp,year,month,dayofmonth,hour,when

# COMMAND ----------

spark = SparkSession.builder.appName("UberETL_july").getOrCreate()

# COMMAND ----------

df_bronze_july = spark.read.format("csv")\
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_july_2014.csv")

# COMMAND ----------

df_bronze_july.show(5)


# COMMAND ----------

df_bronze_july.printSchema()

# COMMAND ----------

df_july = df_bronze_july.withColumnRenamed("Date/Time","datetime")\
    .withColumnRenamed("Lat","lat")\
    .withColumnRenamed("Lon","lon")\
    .withColumnRenamed("Base","base")

# COMMAND ----------

df_july.printSchema()

# COMMAND ----------

df_july = df_july.withColumn("pickup_timestamp",to_timestamp(col("datetime"), "M/d/yyyy H:mm:ss"))

# COMMAND ----------

df_july.show(5)

# COMMAND ----------

df_july = df_july.drop("datetime")

# COMMAND ----------

df_july.show(5)


# COMMAND ----------

df_july = df_july.withColumn("year",year("pickup_timestamp"))\
        .withColumn("month",month("pickup_timestamp"))\
        .withColumn("day",dayofmonth("pickup_timestamp"))\
        .withColumn("hour",hour("pickup_timestamp"))

# COMMAND ----------

df_july.show(5)

# COMMAND ----------

df_july = df_july.filter(
  (col("lat").between(-90,90)) &
  (col("lon").between(-180,180))
  )

# COMMAND ----------

df_july = df_july.dropna(
    subset = ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_july = df_july.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_july.printSchema()

# COMMAND ----------

df_july.show(10)

# COMMAND ----------

df_july.write.format("delta")\
    .mode("overwrite") \
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups_july")