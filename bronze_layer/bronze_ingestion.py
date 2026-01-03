# bronze_ingestion.py
from pyspark.sql import SparkSession

# ------------------------------
# 1️⃣ Spark Session Create
# ------------------------------
spark = SparkSession.builder \
    .appName("Uber_Bronze_Layer") \
    .getOrCreate()

# ------------------------------
# 2️⃣ Define Paths for Raw CSV
# ------------------------------
# Note: CSV files are in Databricks Volume (not GitHub)
bronze_files = {
    "april": "/Volumes/ubers_data/bronze/uber_pickups_april.csv",
    "may": "/Volumes/ubers_data/bronze/uber_pickups_may.csv",
    "june": "/Volumes/ubers_data/bronze/uber_pickups_june.csv",
    "july": "/Volumes/ubers_data/bronze/uber_pickups_july.csv",
    "august": "/Volumes/ubers_data/bronze/uber_pickups_august.csv",
    "september": "/Volumes/ubers_data/bronze/uber_pickups_september.csv"
}

# ------------------------------
# 3️⃣ Function to Read & Write Delta
# ------------------------------
def ingest_bronze(month_name, path):
    """
    Read raw CSV from Bronze layer and write to Delta (Bronze)
    """
    df = spark.read.option("header", True).csv(path)
    
    # Optional: show schema
    print(f"Schema for {month_name}:")
    df.printSchema()
    
    # Write to Bronze Delta folder
    delta_path = f"/Volumes/ubers_data/bronze/{month_name}_delta"
    df.write.format("delta").mode("overwrite").save(delta_path)
    
    print(f"{month_name} ingested to Bronze Delta: {delta_path}\n")
    return df

# ------------------------------
# 4️⃣ Ingest Each Month
# ------------------------------
bronze_dfs = {}

for month, path in bronze_files.items():
    bronze_dfs[month] = ingest_bronze(month, path)

# ------------------------------
# 5️⃣ Optional: Combine All Months (if needed)
# ------------------------------
# Uncomment if you want a single Bronze dataframe for all months
# from functools import reduce
# from pyspark.sql import DataFrame
# combined_bronze = reduce(DataFrame.unionByName, bronze_dfs.values())
# combined_bronze.show(5)

print("✅ Bronze Layer ingestion complete for all months.")