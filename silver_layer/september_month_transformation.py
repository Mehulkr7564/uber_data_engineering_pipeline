# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

from pyspark.sql.functions import col,to_timestamp,year,month,day,when,hour,dayofmonth

# COMMAND ----------

spark = SparkSession.builder.appName("UberETL_september").getOrCreate()

# COMMAND ----------

df_bronze_september = spark.read.format("csv")\
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_september_2014.csv")

# COMMAND ----------

df_bronze_september.printSchema()

# COMMAND ----------

df_bronze_september.show(5)

# COMMAND ----------

df_bronze_september.show(5)

# COMMAND ----------

df_september = df_bronze_september.withColumnRenamed("Date/Time","datetime")\
    .withColumnRenamed("Lat","lat")\
    .withColumnRenamed("Lon","lon")\
    .withColumnRenamed("Base","base")

# COMMAND ----------

df_september = df_september.withColumn("pickup_timestamp",to_timestamp(col("datetime"), "M/d/yyyy H:mm:ss"))

# COMMAND ----------

df_september.show(5)

# COMMAND ----------

df_september = df_september.drop("datetime")

# COMMAND ----------

df_september.show(5)

# COMMAND ----------

df_september = df_september.withColumn("year",year("pickup_timestamp"))\
        .withColumn("month",month("pickup_timestamp"))\
        .withColumn("day",dayofmonth("pickup_timestamp"))\
        .withColumn("hour",hour("pickup_timestamp"))


# COMMAND ----------

df_september.show(5)

# COMMAND ----------

df_september = df_september.filter(
  (col("lat").between(-90,90)) &
  (col("lon").between(-180,180))
  )

# COMMAND ----------

df_september = df_september.dropna(
    subset = ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_september = df_september.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_september.show(5)

# COMMAND ----------

df_september.write.format("delta")\
    .mode("overwrite")\
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups_september")

# COMMAND ----------

silver_df = spark.read.format("delta")\
    .load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_september")

silver_df.printSchema()
silver_df.show(10,truncate=False)

# COMMAND ----------

silver_df.groupBy("month").count().orderBy("month").show()
silver_df.selectExpr("count(*) as total_rows").show()