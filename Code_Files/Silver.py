from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Schema of the ride JSON events coming from Event Hub
ride_schema = StructType([
    StructField('ride_id', StringType(), True),
    StructField('confirmation_number', StringType(), True),
    StructField('passenger_id', StringType(), True),
    StructField('driver_id', StringType(), True),
    StructField('vehicle_id', StringType(), True),
    StructField('pickup_location_id', StringType(), True),
    StructField('dropoff_location_id', StringType(), True),
    StructField('vehicle_type_id', LongType(), True),
    StructField('vehicle_make_id', LongType(), True),
    StructField('payment_method_id', LongType(), True),
    StructField('ride_status_id', LongType(), True),
    StructField('pickup_city_id', LongType(), True),
    StructField('dropoff_city_id', LongType(), True),
    StructField('cancellation_reason_id', LongType(), True),
    StructField('passenger_name', StringType(), True),
    StructField('passenger_email', StringType(), True),
    StructField('passenger_phone', StringType(), True),
    StructField('driver_name', StringType(), True),
    StructField('driver_rating', DoubleType(), True),
    StructField('driver_phone', StringType(), True),
    StructField('driver_license', StringType(), True),
    StructField('vehicle_model', StringType(), True),
    StructField('vehicle_color', StringType(), True),
    StructField('license_plate', StringType(), True),
    StructField('pickup_address', StringType(), True),
    StructField('pickup_latitude', DoubleType(), True),
    StructField('pickup_longitude', DoubleType(), True),
    StructField('dropoff_address', StringType(), True),
    StructField('dropoff_latitude', DoubleType(), True),
    StructField('dropoff_longitude', DoubleType(), True),
    StructField('distance_miles', DoubleType(), True),
    StructField('duration_minutes', LongType(), True),
    StructField('booking_timestamp', StringType(), True),
    StructField('pickup_timestamp', StringType(), True),
    StructField('dropoff_timestamp', StringType(), True),
    StructField('base_fare', DoubleType(), True),
    StructField('distance_fare', DoubleType(), True),
    StructField('time_fare', DoubleType(), True),
    StructField('surge_multiplier', DoubleType(), True),
    StructField('subtotal', DoubleType(), True),
    StructField('tip_amount', DoubleType(), True),
    StructField('total_fare', DoubleType(), True),
    StructField('rating', DoubleType(), True)
])


# Staging table that receives both bulk (historical) and streaming rides
dp.create_streaming_table("stg_rides")


# Flow 1: historical rides loaded once into bronze
@dp.append_flow(
    target = "stg_rides"
)
def rides_bulk():
    df = spark.readStream.table("bulk_rides")
    return df


# Flow 2: live rides from Event Hub (Kafka), parsed from JSON
@dp.append_flow(
    target = "stg_rides"
)
def rides_stream():
    df = spark.readStream.table("rides_raw")
    df_parsed = df.withColumn("parsed_rides", from_json(col("rides"), ride_schema))\
                .select("parsed_rides.*")
    return df_parsed
