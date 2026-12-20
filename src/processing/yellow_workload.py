from utils.storage import read_normalize_parquet_files
from config.settings import*
from pyspark.sql import functions as F



def yellow_taxi_workload(s3, spark):

    ## read yellow taxi data from the object storage
    df = read_normalize_parquet_files(s3, spark)

    ## read the lookup file from the object storage
    df_lookup = spark.read.csv(
        f"s3a://{BUCKET_NAME}/bronze/taxi_zone_lookup.csv",
        header=True,
        inferSchema=True
    )

    ## filter invalid and irrelevant trips
    df_filtered = df.filter(
        (F.col("trip_distance") > 0) &
        (F.col("fare_amount") > 0) &
        (F.col("total_amount") > 0) &
        (F.col("passenger_count") > 0) &
        (F.col("tpep_pickup_datetime").isNotNull()) &
        (F.col("tpep_dropoff_datetime").isNotNull())
    )

    ## create calculated / derived columns
    df_enriched = (
        df_filtered
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp("tpep_dropoff_datetime") -
            F.unix_timestamp("tpep_pickup_datetime")) / 60
        )
        .withColumn(
            "revenue_per_mile",
            F.col("total_amount") / F.col("trip_distance")
        )
        .withColumn(
            "pickup_hour",
            F.hour("tpep_pickup_datetime")
        )
        .withColumn(
            "pickup_day",
            F.to_date("tpep_pickup_datetime")
        )
        .filter(
            (F.col("trip_duration_minutes") > 0) &
            (F.col("trip_duration_minutes") <= 180)
        )
    )

    ## prepare pickup lookup and dropoff lookup
    pickup_zones = df_lookup.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("PU_Borough"),
        F.col("Zone").alias("PU_Zone")
    )

    dropoff_zones = df_lookup.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("DO_Borough"),
        F.col("Zone").alias("DO_Zone")
    )

    ## join with both lookup tables
    df_joined = (
        df_enriched
        .join(pickup_zones, "PULocationID", "inner")
        .join(dropoff_zones, "DOLocationID", "inner")
    )

    ## workload on the data
    df_result = (
        df_joined
        .groupBy(
            "PU_Borough",
            "PU_Zone",
            "DO_Borough",
            "DO_Zone"
        )
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_revenue"),
            F.avg("trip_distance").alias("avg_distance"),
            F.avg("trip_duration_minutes").alias("avg_duration"),
            F.avg("revenue_per_mile").alias("avg_revenue_per_mile"),
            F.sum("passenger_count").alias("total_passengers")
        )
    )

    df_result = df_result.orderBy(
        F.desc("total_revenue")
    )

    ## trigger an action
    df_result.show(20, truncate=False)