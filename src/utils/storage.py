import boto3
from config.settings import*
from pyspark.sql.functions import col
from functools import reduce
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType,
    StructField,
    DoubleType,
    TimestampNTZType,
    StringType,
    LongType
)

taxi_schema = StructType([
    StructField("VendorID", DoubleType(), True),
    StructField("tpep_pickup_datetime", TimestampNTZType(), True),
    StructField("tpep_dropoff_datetime", TimestampNTZType(), True),
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", DoubleType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", LongType(), True),
    StructField("DOLocationID", LongType(), True),
    StructField("payment_type", LongType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("Airport_fee", DoubleType(), True),
])

def create_bucket(BUCKET_NAME,s3_client):
  
    s3_client.create_bucket(Bucket=BUCKET_NAME)
    print(f"Bucket {BUCKET_NAME} created successfully!")


def read_normalize_parquet_files(s3, spark, year=""):
    

    files = []

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET_NAME,
        Prefix=f"bronze/yellow/{year}"
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                files.append(obj["Key"])

    files.sort()


    dataframes = []

    for file in files:

        # Read directly from Garage
        df_temp = spark.read.parquet(
            f"s3a://{BUCKET_NAME}/{file}"
        )

        # Normalize column names
        if "airport_fee" in df_temp.columns:
            df_temp = df_temp.withColumnRenamed(
                "airport_fee", "Airport_fee"
            )

        # Normalize data types
        for field in taxi_schema.fields:
            if field.name in df_temp.columns:
                df_temp = df_temp.withColumn(
                    field.name,
                    col(field.name).cast(field.dataType)
                )

        dataframes.append(df_temp)

    # Combine all monthly files
    df = reduce(
        lambda df1, df2: df1.unionByName(
            df2, allowMissingColumns=True
        ),
        dataframes
    )
    return df
