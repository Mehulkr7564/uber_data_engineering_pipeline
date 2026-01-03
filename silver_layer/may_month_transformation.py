# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col,to_timestamp,year,month,dayofmonth,hour,when

# COMMAND ----------

spark = SparkSession.builder.appName("UberETL_May").getOrCreate()

# COMMAND ----------

df_may_bronze = spark.read.format("csv")\
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_may_2014.csv")

# COMMAND ----------

df_may_bronze.printSchema()

# COMMAND ----------

df_may_bronze.show()


# COMMAND ----------

df_may = df_may_bronze.withColumnRenamed(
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

df_may.printSchema()

# COMMAND ----------

df_may = df_may.withColumn(
    "pickup_timestamp",
    to_timestamp(col("datetime"), "M/d/yyyy H:mm:ss")
)

# COMMAND ----------

df_may = df_may.drop("datetime")

# COMMAND ----------

df_may = df_may \
    .withColumn("year",year("pickup_timestamp"))\
    .withColumn("month",month("pickup_timestamp"))\
    .withColumn("day",dayofmonth("Pickup_timestamp"))\
    .withColumn("hour",hour("pickup_timestamp"))

# COMMAND ----------

df_may = df_may.filter(
    (col("lat").between(-90, 90)) &
    (col("lon").between(-180, 180))
)

# COMMAND ----------

df_may = df_may.dropna(
    subset = ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_may = df_may.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_may.printSchema()

# COMMAND ----------

df_may.write.format("delta")\
    .mode("overwrite") \
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups_may")