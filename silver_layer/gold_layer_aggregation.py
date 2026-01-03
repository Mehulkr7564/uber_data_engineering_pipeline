# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

spark = SparkSession.builder.appName("gold_layer").getOrCreate()


# COMMAND ----------

df_april = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups/")
df_may = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_may/")
df_june = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_june/")
df_july = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_july/")
df_august = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_august/")
df_september = spark.read.format("delta").load("/Volumes/ubers_data/silver/silver_volume/uber_pickups_september/")
    

# COMMAND ----------

silver_df = df_april.unionByName(df_may)\
    .unionByName(df_june)\
    .unionByName(df_july)\
    .unionByName(df_august)\
    .unionByName(df_september)

# COMMAND ----------

silver_df.groupBy("month").count().orderBy("month").show()

# COMMAND ----------

from pyspark.sql.functions import count

# COMMAND ----------

gold_day_hour = silver_df.groupBy(
    "year",
    "month",
    "day",
    "hour"
).agg(
    count("*").alias("total_trips")
)

# COMMAND ----------

gold_day_hour.show(1000)
gold_day_hour.printSchema()

# COMMAND ----------

gold_day_hour.select("month").distinct().orderBy("month").show()

# COMMAND ----------

gold_day_hour.write.format("delta")\
    .mode("overwrite")\
    .save("/Volumes/ubers_data/gold/gold_data")


# COMMAND ----------

display(spark.read.format("delta").load("/Volumes/ubers_data/gold/gold_data"))

# COMMAND ----------

gold_monthly = silver_df.groupBy(
    "year",
    "month"
).agg(
    count("*").alias("total_trips")
).orderBy("year","month")

gold_monthly.show()

# COMMAND ----------

gold_monthly.write.format("delta")\
    .mode("overwrite")\
    .save("/Volumes/ubers_data/gold/gold_data")