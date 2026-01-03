# Databricks notebook source
from pyspark.sql import SparkSession

# COMMAND ----------

from pyspark.sql.functions import col,year,month,to_timestamp,dayofmonth,hour,when

# COMMAND ----------

spark = SparkSession.builder.appName("UberETL_August").getOrCreate()

# COMMAND ----------

df_bronze_august = spark.read.format("csv")\
    .option("header","true")\
    .option("inferSchema","true")\
    .load("/Volumes/ubers_data/bronze/u/uber_raw_data_august_2014.csv")

# COMMAND ----------

df_bronze_august.printSchema()

# COMMAND ----------

df_bronze_august.show(5)

# COMMAND ----------

df_bronze_august.count()

# COMMAND ----------


col_count = len(df_bronze_august.columns)
print("Total Columns:", col_count)


# COMMAND ----------


for c in df_bronze_august.columns:
    count_null = df_bronze_august.filter(col(c).isNull()).count()
    print(f"{c}: {count_null}")


# COMMAND ----------

df_august = df_bronze_august.withColumnRenamed("Date/Time","datetime")

# COMMAND ----------

df_august.printSchema()
df_august.show(5)
df_august.count()

# COMMAND ----------

df_august = df_august.withColumn("pickup_timestamp",to_timestamp(col("datetime"),"M/d/yyyy H:mm:ss"))

# COMMAND ----------

df_august.show(5)

# COMMAND ----------

df_august = df_august.withColumnRenamed("Lat","lat")\
    .withColumnRenamed("Lon","lon")\
    .withColumnRenamed("Base","base")

# COMMAND ----------

df_august.show(5)

# COMMAND ----------

df_august = df_august.drop("datetime")

# COMMAND ----------

df_august.show(5)

# COMMAND ----------

df_august = df_august.withColumn("year",year("pickup_timestamp"))\
    .withColumn("month",month("pickup_timestamp"))\
    .withColumn("day",dayofmonth("pickup_timestamp"))\
    .withColumn("hour",hour("pickup_timestamp"))


# COMMAND ----------

df_august.show(5)

# COMMAND ----------

df_august = df_august.filter(
    (col("lat").between(-90,90)) &
    (col("lon").between(-180,180))
)

# COMMAND ----------

df_august = df_august.dropna(
    subset = ["lat","lon","pickup_timestamp","base"]
)

# COMMAND ----------

df_august = df_august.dropDuplicates(
    ["pickup_timestamp","lat","lon","base"]
)

# COMMAND ----------

df_august.printSchema()

# COMMAND ----------

df_august.show(5)

# COMMAND ----------

df_august.write.format("delta")\
    .mode("overwrite")\
    .save("/Volumes/ubers_data/silver/silver_volume/uber_pickups_august")