# Bronze layer notebook: loads the raw JSON files from ADLS (copied there by Azure Data Factory) into Delta tables in uber.bronze

import pandas as pd
from pyspark.sql.functions import col, coalesce, current_timestamp, to_timestamp

base_url = "https://dluberprojectdevo.blob.core.windows.net/raw/ingestion"
# Paste your own read-only SAS token here (never commit a real token)
sas = "<YOUR_SAS_TOKEN>"

# Mapping tables: reloaded every run
files = [
    {"file": "map_cities"},
    {"file": "map_cancellation_reasons"},
    {"file": "map_payment_methods"},
    {"file": "map_ride_statuses"},
    {"file": "map_vehicle_makes"},
    {"file": "map_vehicle_types"}
]

for file in files:
    df = pd.read_json(f"{base_url}/{file['file']}.json?{sas}")
    df_spark = spark.createDataFrame(df)

    # map_cities needs updated_at for the SCD Type 2 dim_location
    if file["file"] == "map_cities":
        if "updated_at" in df_spark.columns:
            df_spark = df_spark.withColumn("updated_at", to_timestamp(col("updated_at")))
        elif spark.catalog.tableExists("uber.bronze.map_cities"):
            # keep the old timestamp for unchanged cities, new timestamp for changed ones
            old = spark.createDataFrame(spark.table("uber.bronze.map_cities").select("city_id", "city", "updated_at").toPandas())
            df_spark = df_spark.join(old, ["city_id", "city"], "left") \
                               .withColumn("updated_at", coalesce(col("updated_at"), current_timestamp()))
        else:
            df_spark = df_spark.withColumn("updated_at", current_timestamp())

    # Writing Data To the Bronze Layer
    df_spark.write.format("delta")\
            .mode("overwrite")\
            .option("overwriteSchema", "true")\
            .saveAsTable(f"uber.bronze.{file['file']}")

# bulk_rides is a streaming source for stg_rides, so load it only once
if not spark.catalog.tableExists("uber.bronze.bulk_rides"):
    df = pd.read_json(f"{base_url}/bulk_rides.json?{sas}")
    spark.createDataFrame(df).write.format("delta")\
            .mode("overwrite")\
            .saveAsTable("uber.bronze.bulk_rides")
    print("This will not run more than 1 time")
