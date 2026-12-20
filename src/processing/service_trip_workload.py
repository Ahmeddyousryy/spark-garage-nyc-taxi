from config.settings import*
from pyspark.sql import functions as F



def service_trip_workload_simple (s3, spark):

    df = spark.read.parquet(
        f"s3a://{BUCKET_NAME}/bronze/fhvhv/2024-*.parquet"
    )


    # Filter
    df = df.filter(
        (F.col("trip_miles") > 0) &
        (F.col("trip_time") > 0)
    )

    # Calculate columns
    df = df.withColumn(
        "trip_duration_minutes",
        F.col("trip_time") / 60
    ).withColumn(
        "fare_per_mile",
        F.col("base_passenger_fare") / F.col("trip_miles")
    )

    # Group and aggregate
    result = df.groupBy("PULocationID").agg(
        F.count("*").alias("total_trips"),
        F.avg("trip_miles").alias("avg_distance"),
        F.sum("base_passenger_fare").alias("total_revenue")
    )

    result.show(20)




def service_trip_workload_complex(s3, spark):
        
    df = spark.read.parquet(f"s3a://{BUCKET_NAME}/bronze/fhvhv/2024-*.parquet")
    ## read the lookup file from object storage
    df_lookup = spark.read.csv(
        f"s3a://{BUCKET_NAME}/bronze/taxi_zone_lookup.csv",
        header=True,
        inferSchema=True
    )

    ## filter invalid and irrelevant trips
    df_filtered = df.filter(
        (F.col("trip_miles") > 0) &
        (F.col("base_passenger_fare") > 0) &
        (F.col("trip_time") > 0) &
        (F.col("pickup_datetime").isNotNull()) &
        (F.col("dropoff_datetime").isNotNull())
    )

    ## create calculated / derived columns
    df_enriched = (
        df_filtered
        .withColumn(
            "trip_duration_minutes",
            (
                F.unix_timestamp("dropoff_datetime") -
                F.unix_timestamp("pickup_datetime")
            ) / 60
        )
        .withColumn(
            "revenue_per_mile",
            F.col("base_passenger_fare") / F.col("trip_miles")
        )
        .withColumn(
            "pickup_hour",
            F.hour("pickup_datetime")
        )
        .withColumn(
            "pickup_day",
            F.to_date("pickup_datetime")
        )
        .filter(
            (F.col("trip_duration_minutes") > 0) &
            (F.col("trip_duration_minutes") <= 180)
        )
    )

    ## calculate total passenger charges
    revenue_columns = [
        "base_passenger_fare",
        "tolls",
        "bcf",
        "sales_tax",
        "congestion_surcharge",
        "airport_fee",
        "tips",
        "cbd_congestion_fee"
    ]

    available_revenue_columns = [
        F.coalesce(F.col(c).cast("double"), F.lit(0.0))
        for c in revenue_columns
        if c in df_enriched.columns
    ]

    df_enriched = df_enriched.withColumn(
        "total_revenue",
        sum(available_revenue_columns, F.lit(0.0))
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
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("total_revenue").alias("avg_revenue"),
            F.avg("trip_miles").alias("avg_distance"),
            F.avg("trip_duration_minutes").alias("avg_duration"),
            F.avg("revenue_per_mile").alias("avg_revenue_per_mile"),
            F.sum("driver_pay").alias("total_driver_pay"),
            F.avg("driver_pay").alias("avg_driver_pay")
        )
    )

    df_result = df_result.orderBy(
        F.desc("total_revenue")
    )

    ## trigger an action
    df_result.show(20)