# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col,to_timestamp,year,month,dayofmonth,hour,when

# COMMAND ----------

spark = SparkSession.builder.appName("UberETL_june").getOrCreate()

# COMMAND ----------

df_june_bronze = spark.read.format("CSV") \
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_june_2014.csv")

# COMMAND ----------

df_june_bronze.printSchema()

# COMMAND ----------

df_june_bronze.show(10)

# COMMAND ----------

df_june = df_june_bronze.withColumnRenamed("Date/Time","datetime")\
    .withColumnRenamed("Lat","lat")\
    .withColumnRenamed( "Lon","lon")\
    .withColumnRenamed("Base","base")

# COMMAND ----------

df_june.show(5)

# COMMAND ----------

df_june = df_june.withColumnRenamed("datetime","mehul")

# COMMAND ----------

df_june.show(5)

# COMMAND ----------

df_june = df_june.withColumnRenamed("mehul","datetime")

# COMMAND ----------

df_june = df_june.withColumn(
    "pickup_timestamp",
    to_timestamp(col("datetime"), "M/d/yyyy H:mm:ss")
)

# COMMAND ----------

df_june.show()

# COMMAND ----------

df_june = df_june.drop("datetime")

# COMMAND ----------

df_june.show(5)

# COMMAND ----------

df_june = df_june\
    .withColumn("year",year("pickup_timestamp"))\
    .withColumn("month",month("pickup_timestamp"))\
    .withColumn("day",dayofmonth("pickup_timestamp"))\
    .withColumn("hour",hour("pickup_timestamp"))

# COMMAND ----------

df_june.show(5)

# COMMAND ----------

df_june = df_june.filter(
    (col("lat").between(-90, 90)) &
    (col("lon").between(-180, 180))
)

# COMMAND ----------

df_june = df_june.dropna(
    subset = ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_june = df_june.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_june.printSchema()

# COMMAND ----------

df_june.write.format("delta")\
    .mode("overwrite") \
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups_june")